using System.Buffers;
using System.Data;
using System.Text;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using RabbitMQ.Stream.Client;

namespace SmsGateway.Infrastructure;

public sealed record StorageMaterializationScope(string SourceProducer, long SourcePreviousGeneration,
    string DestinationProducer, Guid DestinationIncarnation, long DestinationGeneration, long ConfirmedOffset);

/// <summary>Materializes a bounded range of confirmed admissions for one journal incarnation.</summary>
public sealed class StorageJournalMaterializer(string connectionString)
{
    public async Task<long> MaterializeTransferBatchAsync(StorageMaterializationScope scope, StreamSystemConfig config,
        CancellationToken token)
    {
        if (scope.SourceProducer == scope.DestinationProducer)
            throw new InvalidOperationException("The transfer source and destination must differ.");
        var locks = new SqlPublishingIdStore(connectionString);
        var order = new[] { scope.SourceProducer, scope.DestinationProducer }.Order(StringComparer.Ordinal).ToArray();
        await using var first = await locks.AcquireProducerAsync(order[0], token);
        await using var second = await locks.AcquireProducerAsync(order[1], token);
        var destination = await ReadAuthorityAsync(scope.DestinationProducer, token);
        if (destination.Incarnation != scope.DestinationIncarnation || destination.Generation != scope.DestinationGeneration)
            throw new InvalidOperationException("The destination does not match the configured incarnation and generation.");
        var source = await ReadAuthorityAsync(scope.SourceProducer, token);
        if (source.Incarnation == destination.Incarnation || source.ScopeId == destination.ScopeId)
            throw new InvalidOperationException("The transfer must use distinct source and destination authorities.");
        await using var db = new SqlConnection(connectionString);
        await db.OpenAsync(token);
        var evidence = await StorageTransferPreflight.ReadStateAsync(db, scope.SourceProducer,
            source, scope.SourcePreviousGeneration, token);
        if (evidence.Events[^1].Offset != scope.ConfirmedOffset)
            throw new InvalidOperationException("The configured ceiling differs from the confirmed source watermark.");

        return await MaterializeAsync(scope.DestinationProducer, destination, config, scope.ConfirmedOffset,
            evidence.Events.ToDictionary(item => item.Offset, item => item.Id), null, token);
    }

    public Task<long> MaterializeBatchAsync(string producer, StreamSystemConfig config, long targetOffset,
        CancellationToken token) => MaterializeBatchAsync(producer, config, targetOffset, null, token);

    internal async Task<long> MaterializeBatchAsync(string producer, StreamSystemConfig config, long targetOffset,
        Func<StreamSystem, Task>? afterCommit, CancellationToken token)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(targetOffset);
        await using var producerLock = await new SqlPublishingIdStore(connectionString).AcquireProducerAsync(producer, token);
        var authority = await ReadAuthorityAsync(producer, token);
        return await MaterializeAsync(producer, authority, config, targetOffset, null, afterCommit, token);
    }

    private async Task<ActiveStreamPublisher> ReadAuthorityAsync(string producer, CancellationToken token) =>
        await new SqlStreamPublisherAuthorityStore(connectionString).ReadActiveStreamAsync(producer, token)
        ?? throw new InvalidOperationException("The journal has no active SQL authority.");

    private async Task<long> MaterializeAsync(string producer, ActiveStreamPublisher authority, StreamSystemConfig config,
        long targetOffset, IReadOnlyDictionary<long, Guid>? confirmedOffsets, Func<StreamSystem, Task>? afterCommit,
        CancellationToken token)
    {
        if (config.VirtualHost != authority.VirtualHost
            || config.UserName != RabbitMqPublisherHandoff.OwnerUser(authority.ScopeId, authority.Generation))
            throw new InvalidOperationException("The journal credential does not match the SQL authority.");

        await using var db = new SqlConnection(connectionString);
        await db.OpenAsync(token);
        await using var read = new SqlCommand("""
            SELECT CommittedOffset FROM integration.StorageConsumerCheckpoints
            WHERE Incarnation = @incarnation AND EffectsCommitted = 1;
            """, db);
        read.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = authority.Incarnation;
        var committed = await read.ExecuteScalarAsync(token) as long? ?? -1;

        var broker = await StreamSystem.Create(config);
        try
        {
            await new StreamEventPositionReader(broker).VerifyIncarnationAsync(authority.Stream, authority.Incarnation, token);
            var reference = StorageTransferPreflight.ConsumerReference;
            var tracked = await broker.TryQueryOffset(reference, authority.Stream);
            var brokerOffset = tracked is ulong offset ? checked((long)offset) : -1;
            if (brokerOffset > committed || targetOffset < committed)
                throw new InvalidOperationException("The broker or requested offset disagrees with durable SQL progress.");
            if (brokerOffset == targetOffset)
                return committed;

            var start = brokerOffset + 1;
            var end = start + Math.Min(targetOffset - start, 127);
            var effects = await ReadBatchAsync(broker, authority, start, end, confirmedOffsets, token);
            if (await ReadAuthorityAsync(producer, token) != authority)
                throw new InvalidOperationException("The SQL journal authority changed during materialization.");
            await CommitAsync(db, authority.Incarnation, committed, end, effects, token);
            if (afterCommit is not null)
                await afterCommit(broker);
            token.ThrowIfCancellationRequested();
            await broker.StoreOffset(reference, authority.Stream, checked((ulong)end));
            using var visibility = CancellationTokenSource.CreateLinkedTokenSource(token);
            visibility.CancelAfter(TimeSpan.FromSeconds(10));
            while (await broker.TryQueryOffset(reference, authority.Stream) != (ulong)end)
                await Task.Delay(50, visibility.Token);
            return end;
        }
        finally
        {
            if (!broker.IsClosed)
                await broker.Close();
        }
    }

    private async Task<HashSet<Guid>> ReadBatchAsync(StreamSystem broker, ActiveStreamPublisher authority,
        long start, long end, IReadOnlyDictionary<long, Guid>? confirmedOffsets, CancellationToken token)
    {
        var result = new TaskCompletionSource<HashSet<Guid>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var effects = new HashSet<Guid>();
        var publications = new SqlPublicationStore(connectionString);
        var next = start;
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(token);
        limit.CancelAfter(TimeSpan.FromSeconds(15));
        var consumer = await broker.CreateRawConsumer(new RawConsumerConfig(authority.Stream)
        {
            OffsetSpec = new OffsetTypeOffset((ulong)start),
            MessageHandler = async (subscription, context, message) =>
            {
                if (result.Task.IsCompleted || limit.IsCancellationRequested)
                    return;
                try
                {
                    if (context.Offset != (ulong)next)
                        throw new InvalidDataException("A journal offset required for materialization is missing.");
                    if (next != 0)
                    {
                        using var envelope = JsonDocument.Parse(message.Data.Contents);
                        var entry = envelope.RootElement;
                        var bytes = message.Data.Contents.ToArray();
                        if (entry.ValueKind != JsonValueKind.Object)
                            throw new InvalidDataException("A journal entry must be an object.");
                        if (entry.TryGetProperty("tx02LookupBarrier", out var barrier))
                        {
                            if (confirmedOffsets?.ContainsKey(next) == true
                                || barrier.ValueKind != JsonValueKind.String || !barrier.TryGetGuid(out var barrierId)
                                || !bytes.AsSpan().SequenceEqual(StreamEventPositionReader.EncodeLookupBarrier(barrierId)))
                                throw new InvalidDataException("An invalid journal barrier cannot advance progress.");
                        }
                        else
                        {
                            if (!entry.TryGetProperty("eventId", out var id)
                                || id.ValueKind != JsonValueKind.String || !id.TryGetGuid(out var eventId))
                                throw new InvalidDataException("The journal entry has no valid event ID.");
                            if (confirmedOffsets is not null &&
                                (!confirmedOffsets.TryGetValue(next, out var expected) || expected != eventId))
                                throw new InvalidDataException("The journal event does not match the transfer scope and offset.");
                            var publication = await publications.ReadConfirmedAsync(eventId, limit.Token);
                            if (publication is not { SchemaVersion: 1 }
                                || !bytes.AsSpan().SequenceEqual(Encoding.UTF8.GetBytes(publication.Envelope)))
                                throw new InvalidDataException("The journal entry does not match a confirmed SQL admission.");
                            effects.Add(eventId);
                        }
                    }
                    else if (!message.Data.Contents.ToArray().AsSpan().SequenceEqual(
                        StreamEventPositionReader.EncodeIncarnationMarker(authority.Incarnation)))
                        throw new InvalidDataException("The journal stream incarnation changed.");

                    if (next++ == end)
                        result.TrySetResult(effects);
                }
                catch (Exception error)
                {
                    result.TrySetException(error);
                }
            },
            ConnectionClosedHandler = _ =>
            {
                result.TrySetException(new IOException("The journal consumer disconnected."));
                return Task.CompletedTask;
            }
        });
        try { return await result.Task.WaitAsync(limit.Token); }
        finally { await consumer.Close(); }
    }

    private static async Task CommitAsync(SqlConnection db, Guid incarnation, long previous, long end,
        HashSet<Guid> effects, CancellationToken token)
    {
        await using var tx = (SqlTransaction)await db.BeginTransactionAsync(IsolationLevel.Serializable, token);
        await using var write = new SqlCommand("""
            IF COALESCE((SELECT CommittedOffset FROM integration.StorageConsumerCheckpoints WITH (UPDLOCK, HOLDLOCK)
                WHERE Incarnation = @incarnation AND EffectsCommitted = 1), -1) <> @previous
                THROW 51065, 'The SQL checkpoint changed during materialization', 1;

            INSERT integration.MaterializedAdmissions (EventId)
                SELECT item.EventId FROM OPENJSON(@events) WITH (EventId uniqueidentifier '$') item
                WHERE NOT EXISTS (SELECT 1 FROM integration.MaterializedAdmissions WITH (UPDLOCK, HOLDLOCK)
                    WHERE EventId = item.EventId);

            IF @end >= @previous
            BEGIN
                UPDATE integration.StorageConsumerCheckpoints
                    SET CommittedOffset = @end, RecordedAt = SYSUTCDATETIME(), EffectsCommitted = 1
                    WHERE Incarnation = @incarnation AND (EffectsCommitted = 0 OR CommittedOffset < @end);
                IF NOT EXISTS (SELECT 1 FROM integration.StorageConsumerCheckpoints WHERE Incarnation = @incarnation)
                    INSERT integration.StorageConsumerCheckpoints (Incarnation, CommittedOffset, EffectsCommitted)
                    VALUES (@incarnation, @end, 1);
            END;
            """, db, tx);
        write.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = incarnation;
        write.Parameters.Add("@previous", SqlDbType.BigInt).Value = previous;
        write.Parameters.Add("@end", SqlDbType.BigInt).Value = end;
        write.Parameters.Add("@events", SqlDbType.NVarChar, -1).Value = JsonSerializer.Serialize(effects);
        await write.ExecuteNonQueryAsync(token);
        await tx.CommitAsync(token);
    }
}
