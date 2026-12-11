using System.Buffers;
using System.Data;
using System.Text;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using RabbitMQ.Stream.Client;

namespace SmsGateway.Infrastructure;

public sealed record StorageMaterializationScope(string SourceProducer, long SourcePreviousGeneration,
    string DestinationProducer, Guid DestinationIncarnation, long DestinationGeneration, long ConfirmedOffset);

public sealed record StorageContinuationScope(string Producer, Guid Incarnation, long Generation, long ConfirmedOffset);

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

    public Task<long> ContinueBatchAsync(StorageContinuationScope scope, StreamSystemConfig config,
        CancellationToken token) => ContinueBatchAsync(scope, config, null, token);

    internal async Task<long> ContinueBatchAsync(StorageContinuationScope scope, StreamSystemConfig config,
        Func<StreamSystem, Task>? afterCommit, CancellationToken token)
    {
        await using var producerLock = await new SqlPublishingIdStore(connectionString).AcquireProducerAsync(scope.Producer, token);
        var authority = await ReadAuthorityAsync(scope.Producer, token);
        if (authority.Incarnation != scope.Incarnation || authority.Generation != scope.Generation
            || authority.CutoverBarrierOffset is not long seal || scope.ConfirmedOffset <= seal || scope.ConfirmedOffset >= 10_000)
            throw new InvalidOperationException("Continuation requires a completed TX14 destination and a supported post-cutover ceiling.");
        return await MaterializeAsync(scope.Producer, authority, config, scope.ConfirmedOffset, null, afterCommit, token, seal);
    }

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
        CancellationToken token, long? continuationSeal = null)
    {
        if (authority.CutoverBarrierOffset is not null && continuationSeal is null)
            throw new InvalidOperationException("Use scoped continuation after TX14 cutover.");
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
            var reader = new StreamEventPositionReader(broker);
            await reader.VerifyIncarnationAsync(authority.Stream, authority.Incarnation, token);
            var reference = StorageTransferPreflight.ConsumerReference;
            var tracked = await broker.TryQueryOffset(reference, authority.Stream);
            var brokerOffset = tracked is ulong offset ? checked((long)offset) : -1;
            if (brokerOffset > committed || targetOffset < committed)
                throw new InvalidOperationException("The broker or requested offset disagrees with durable SQL progress.");
            var start = brokerOffset + 1;
            var end = start + Math.Min(targetOffset - start, 127);
            if (continuationSeal is long seal)
            {
                if (brokerOffset < seal - 1)
                    throw new InvalidOperationException("The broker checkpoint predates the imported TX14 history.");
                var batch = await ReadDestinationBatchAsync(db, producer, authority, seal, brokerOffset, targetOffset, token);
                confirmedOffsets = batch;
                end = batch.Keys.Max();
            }
            if (brokerOffset == targetOffset)
                return committed;

            var effects = await ReadBatchAsync(broker, authority, start, end, confirmedOffsets, continuationSeal, token);
            if (await ReadAuthorityAsync(producer, token) != authority)
                throw new InvalidOperationException("The SQL journal authority changed during materialization.");
            var physicalSlots = await reader.ReadPhysicalSlotsAsync(authority.Stream, token);
            await CommitAsync(db, producer, authority, committed, end, effects, physicalSlots, token);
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

    private static async Task<Dictionary<long, Guid>> ReadDestinationBatchAsync(SqlConnection db, string producer,
        ActiveStreamPublisher authority, long seal, long brokerOffset, long target, CancellationToken token)
    {
        // Put the requested ceiling first so an unsupported ceiling fails before processing any effects.
        await using var command = new SqlCommand("""
            SELECT TOP (129) c.StreamOffset, c.EventId
            FROM integration.PublicationConfirmations c
            JOIN integration.OutboxEvents o ON o.EventId = c.EventId AND o.PublishedAt = c.ConfirmedAt
            JOIN integration.StreamRelayAssignments a ON a.EventId = c.EventId AND a.ProducerName = @producer
            JOIN integration.StreamPublishingIds i ON i.EventId = c.EventId AND i.ProducerName = @producer
            WHERE c.StreamIncarnation = @incarnation AND c.StreamPartition = @stream
                AND o.EventType = 'AdmissionRecorded' AND c.StreamOffset > @seal
                AND (c.StreamOffset = @target OR (c.StreamOffset > @broker AND c.StreamOffset < @target))
            ORDER BY CASE WHEN c.StreamOffset = @target THEN 0 ELSE 1 END, c.StreamOffset;
            """, db);
        command.Parameters.Add("@producer", SqlDbType.NVarChar, 128).Value = producer;
        command.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = authority.Incarnation;
        command.Parameters.Add("@stream", SqlDbType.NVarChar, 128).Value = authority.Stream;
        command.Parameters.Add("@seal", SqlDbType.BigInt).Value = seal;
        command.Parameters.Add("@broker", SqlDbType.BigInt).Value = brokerOffset;
        command.Parameters.Add("@target", SqlDbType.BigInt).Value = target;
        await using var rows = await command.ExecuteReaderAsync(token);
        if (!await rows.ReadAsync(token) || rows.GetInt64(0) != target)
            throw new InvalidOperationException("The ceiling has no confirmed publication for this TX14 destination.");
        var lastEvent = rows.GetGuid(1);
        var batch = new Dictionary<long, Guid>();
        while (await rows.ReadAsync(token))
            batch.Add(rows.GetInt64(0), rows.GetGuid(1));
        if (batch.Count < 128)
            batch.Add(target, lastEvent);
        return batch;
    }

    private async Task<HashSet<Guid>> ReadBatchAsync(StreamSystem broker, ActiveStreamPublisher authority,
        long start, long end, IReadOnlyDictionary<long, Guid>? confirmedOffsets, long? continuationSeal, CancellationToken token)
    {
        var result = new TaskCompletionSource<HashSet<Guid>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var effects = new HashSet<Guid>();
        var publications = new SqlPublicationStore(connectionString);
        var expected = new Queue<long>((confirmedOffsets?.Keys ?? Enumerable.Empty<long>())
            .Where(offset => offset >= start && offset <= end).Order());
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
                    if (context.Offset != (ulong)next
                        && !StreamEventPositionReader.IsTrackingGap(context, (ulong)next, continuationSeal))
                        throw new InvalidDataException("A journal offset required for materialization is missing.");
                    var offset = checked((long)context.Offset);
                    if (offset > end || (expected.TryPeek(out var required) && required < offset))
                        throw new InvalidDataException("A confirmed event was skipped before the materialization ceiling.");
                    if (offset != 0)
                    {
                        using var envelope = JsonDocument.Parse(message.Data.Contents);
                        var entry = envelope.RootElement;
                        var bytes = message.Data.Contents.ToArray();
                        if (entry.ValueKind != JsonValueKind.Object)
                            throw new InvalidDataException("A journal entry must be an object.");
                        if (entry.TryGetProperty("tx02LookupBarrier", out var barrier))
                        {
                            if (confirmedOffsets?.ContainsKey(offset) == true
                                || barrier.ValueKind != JsonValueKind.String || !barrier.TryGetGuid(out var barrierId)
                                || !bytes.AsSpan().SequenceEqual(StreamEventPositionReader.EncodeLookupBarrier(barrierId)))
                                throw new InvalidDataException("An invalid journal barrier cannot advance progress.");
                        }
                        else
                        {
                            if (offset == continuationSeal)
                                throw new InvalidDataException("The cutover closing barrier is missing.");
                            if (!entry.TryGetProperty("eventId", out var id)
                                || id.ValueKind != JsonValueKind.String || !id.TryGetGuid(out var eventId))
                                throw new InvalidDataException("The journal entry has no valid event ID.");
                            if (confirmedOffsets is not null &&
                                (!confirmedOffsets.TryGetValue(offset, out var expectedEvent) || expectedEvent != eventId))
                                throw new InvalidDataException("The journal event does not match the transfer scope and offset.");
                            var publication = await publications.ReadConfirmedAsync(eventId, limit.Token);
                            if (publication is not { SchemaVersion: 1 }
                                || !bytes.AsSpan().SequenceEqual(Encoding.UTF8.GetBytes(publication.Envelope)))
                                throw new InvalidDataException("The journal entry does not match a confirmed SQL admission.");
                            effects.Add(eventId);
                            if (confirmedOffsets is not null)
                                expected.Dequeue();
                        }
                    }
                    else if (!message.Data.Contents.ToArray().AsSpan().SequenceEqual(
                        StreamEventPositionReader.EncodeIncarnationMarker(authority.Incarnation)))
                        throw new InvalidDataException("The journal stream incarnation changed.");

                    next = offset + 1;
                    if (offset == end)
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

    private static async Task CommitAsync(SqlConnection db, string producer, ActiveStreamPublisher authority, long previous,
        long end, HashSet<Guid> effects, int physicalSlots, CancellationToken token)
    {
        await using var tx = (SqlTransaction)await db.BeginTransactionAsync(IsolationLevel.Serializable, token);
        await SqlStreamRelayBudget.ReserveTrackingAsync(db, tx, producer, authority, physicalSlots, token);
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
        write.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = authority.Incarnation;
        write.Parameters.Add("@previous", SqlDbType.BigInt).Value = previous;
        write.Parameters.Add("@end", SqlDbType.BigInt).Value = end;
        write.Parameters.Add("@events", SqlDbType.NVarChar, -1).Value = JsonSerializer.Serialize(effects);
        await write.ExecuteNonQueryAsync(token);
        await tx.CommitAsync(token);
    }
}
