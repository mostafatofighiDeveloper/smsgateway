using System.Data;
using System.Net;
using System.Text;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using RabbitMQ.Stream.Client;
using SmsGateway.Application;
using SmsGateway.Infrastructure;

internal static class Tx14FirstPublicationTest
{
    public static async Task<(Guid EventId, long Offset)> RunAsync(string connection, SqlConnection db, StreamSystem observation, IPEndPoint endpoint,
        string destination, Guid incarnation, StreamSystemConfig owner, long importedBarrierOffset,
        Func<byte[], Task>? appendProbe, TimeSpan timeout)
    {
        var pending = new SqlPendingOutbox(connection, destination);
        var eventId = (await pending.ReadPendingIdsAsync(2, default)).Single();
        var store = new SqlPublicationStore(connection);
        var publication = await store.ReadPendingAsync(eventId, default)
            ?? throw new InvalidOperationException("The first destination Outbox event was missing.");
        var startingBudget = await ReadBudgetAsync();
        var ids = new SqlPublishingIdStore(connection);
        var authorities = new SqlStreamPublisherAuthorityStore(connection);
        var budget = new SqlStreamRelayBudget(connection);
        if (await observation.QuerySequence(destination, destination) != 0)
            throw new InvalidOperationException("The first destination publisher sequence was already used.");

        await using (var proxy = new ConfirmationCutRelay(endpoint))
        {
            var faulted = new RabbitConfirmedJournal(destination, owner with
            {
                Endpoints = [proxy.Endpoint],
                AddressResolver = new AddressResolver(proxy.Endpoint)
            }, ids, authorities, budget);
            try
            {
                await new PublishOutboxEvent(store, faulted).ExecuteAsync(eventId, default);
                throw new InvalidOperationException("The Outbox was confirmed despite the reset.");
            }
            catch (Exception error) when (error is IOException or TimeoutException && proxy.Cut.IsCompletedSuccessfully) { }
        }

        if (await store.ReadPendingAsync(eventId, default) is null
            || await observation.QuerySequence(destination, destination) != 1
            || await ReadBudgetAsync() != startingBudget + 4)
            throw new InvalidOperationException("The cut did not leave exactly one broker append and one pending SQL event.");
        var originalOffset = await StreamReplayCheck.ReadOffsetAsync(observation, destination, publication.Envelope, timeout);
        if (originalOffset <= (ulong)importedBarrierOffset + 1)
            throw new InvalidOperationException("The scenario did not observe a RabbitMQ tracking offset gap.");

        var restarted = new RabbitConfirmedJournal(destination, owner, ids, authorities, budget);
        var pump = new OutboxPump(pending, new PublishOutboxEvent(store, restarted));
        if (await pump.RunOnceAsync(1, default) != 1 || await pump.RunOnceAsync(1, default) != 0
            || await observation.QuerySequence(destination, destination) != 1
            || await ReadBudgetAsync() != startingBudget + 8)
            throw new InvalidOperationException("Replay changed the publisher sequence, budget or pending selection.");

        if (appendProbe is not null)
            await appendProbe(StreamEventPositionReader.EncodeLookupBarrier(Guid.NewGuid()));
        var tail = await new StreamEventPositionReader(observation).ReadLastUserOffsetAsync(destination, default);
        var brokerPosition = await RequireSingleEventAsync(tail);
        await using var verify = new SqlCommand("""
            SELECT c.StreamIncarnation, c.StreamPartition, c.StreamOffset, i.PublishingId
            FROM integration.PublicationConfirmations c
            JOIN integration.OutboxEvents o ON o.EventId = c.EventId AND o.PublishedAt = c.ConfirmedAt
            JOIN integration.StreamPublishingIds i ON i.EventId = c.EventId
            WHERE c.EventId = @event AND i.ProducerName = @producer;
            """, db);
        verify.Parameters.Add("@event", SqlDbType.UniqueIdentifier).Value = eventId;
        verify.Parameters.Add("@producer", SqlDbType.NVarChar, 128).Value = destination;
        await using var row = await verify.ExecuteReaderAsync();
        if (brokerPosition != originalOffset || !await row.ReadAsync()
            || new JournalPosition(row.GetGuid(0), row.GetString(1), row.GetInt64(2))
                != new JournalPosition(incarnation, destination, (long)originalOffset)
            || row.GetInt64(3) != 1 || await row.ReadAsync())
            throw new InvalidOperationException("SQL did not confirm the single event at its original broker offset.");
        Console.WriteLine(FormattableString.Invariant(
            $"TX14_FIRST_OUTBOX_RECOVERED offset={originalOffset} tracking_gap={originalOffset - (ulong)importedBarrierOffset - 1} publishing_id=1 broker_copies=1 sql_confirmations=1 replay_slots=4"));
        return (eventId, (long)originalOffset);

        async Task<int> ReadBudgetAsync()
        {
            await using var query = new SqlCommand(
                "SELECT Reserved FROM integration.StreamRelayBudgets WHERE Incarnation = @incarnation;", db);
            query.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = incarnation;
            return (int)(await query.ExecuteScalarAsync())!;
        }

        async Task<ulong> RequireSingleEventAsync(ulong endOffset)
        {
            var matches = new List<ulong>();
            var done = new TaskCompletionSource<ulong>(TaskCreationOptions.RunContinuationsAsynchronously);
            var consumer = await observation.CreateRawConsumer(new RawConsumerConfig(destination)
            {
                OffsetSpec = new OffsetTypeFirst(),
                MessageHandler = (_, context, message) =>
                {
                    if (done.Task.IsCompleted)
                        return Task.CompletedTask;
                    var body = Encoding.UTF8.GetString(message.Data.Contents);
                    if (context.Offset == endOffset)
                    {
                        if (matches.Count == 1) done.TrySetResult(matches[0]);
                        else done.TrySetException(new InvalidDataException("A duplicate or missing destination event was observed."));
                        return Task.CompletedTask;
                    }
                    using var entry = JsonDocument.Parse(body);
                    if (entry.RootElement.TryGetProperty("eventId", out var id) && id.GetGuid() == eventId)
                    {
                        if (body == publication.Envelope) matches.Add(context.Offset);
                        else done.TrySetException(new InvalidDataException("The destination contains conflicting event bytes."));
                    }
                    return Task.CompletedTask;
                }
            });
            try { return await done.Task.WaitAsync(timeout); }
            finally { await consumer.Close(); }
        }
    }
}
