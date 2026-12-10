using System.Data;
using System.Diagnostics;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using RabbitMQ.Stream.Client;
using SmsGateway.Application;
using SmsGateway.Infrastructure;

internal static class StreamRotationLoadTest
{
    public const int Events = 12;
    private const int PlannedCuts = 3;

    public static async Task RunAsync(string connection, SqlConnection db, StreamSystem observation, long customer,
        string source, string destination, Guid incarnation, StreamSystemConfig sourceBroker,
        StreamSystemConfig destinationBroker, IPEndPoint endpoint, int allowance)
    {
        var admission = new SqlAdmission(connection);
        var store = new SqlPublicationStore(connection);
        var pending = new SqlPendingOutbox(connection, source);
        var destinationPending = new SqlPendingOutbox(connection, destination);
        var authorities = new SqlStreamPublisherAuthorityStore(connection);
        var ids = new SqlPublishingIdStore(connection);
        var budget = new SqlStreamRelayBudget(connection);
        var rotation = new StreamRouteRotation(connection);
        var reader = new StreamEventPositionReader(observation);
        var admissions = new AdmissionResult[Events];
        var admissionTimer = Stopwatch.StartNew();
        foreach (var group in Enumerable.Range(0, Events).Chunk(3))
        {
            var receipts = await Task.WhenAll(group.Select(AdmitAsync));
            for (var index = 0; index < group.Length; index++)
            {
                var result = receipts[index];
                if (result.ErrorCode is not null || result.IsReplay || result.SubmissionId is null)
                    throw new InvalidOperationException("The load fixture could not accept all unique requests.");
                admissions[group[index]] = result;
            }
        }
        // Exactly the margin should remain after the source admits the fixed input set.
        await RequireAdmissionBlockedAsync(Events);
        admissionTimer.Stop();
        await using var partsQuery = new SqlCommand("""
            SELECT COUNT(*) FROM messaging.Parts p
            JOIN messaging.Messages m ON m.Id = p.MessageId
            JOIN messaging.Submissions s ON s.Id = m.SubmissionId WHERE s.CustomerId = @customer;
            """, db);
        partsQuery.Parameters.Add("@customer", SqlDbType.BigInt).Value = customer;
        var acceptedParts = (int)(await partsQuery.ExecuteScalarAsync())!;
        if (acceptedParts != Events * 2)
            throw new InvalidOperationException("The admitted part count did not match the mixed input.");
        await rotation.PauseAsync(customer, source, default);
        var events = await pending.ReadPendingIdsAsync(Events + 1, default);
        if (events.Count != Events)
            throw new InvalidOperationException("The source Outbox did not have the expected pending load.");

        var sourceJournal = new RabbitConfirmedJournal(source, sourceBroker, ids, authorities, budget);
        var sourcePump = new OutboxPump(pending, new PublishOutboxEvent(store, sourceJournal));
        var envelopes = new List<PublicationEvent>();
        var disconnects = 0;
        var replayResponses = 0;
        var capacityBlocked = false;
        var drainTimer = Stopwatch.StartNew();
        for (var index = 0; index < events.Count; index++)
        {
            var eventId = events[index];
            var publication = await store.ReadPendingAsync(eventId, default)
                ?? throw new InvalidOperationException("A source event disappeared before publication.");
            envelopes.Add(publication);
            // Two successive lost confirmations for one event and one later in the drain.
            var cuts = index switch { 0 => 2, Events / 2 => 1, _ => 0 };
            for (var cut = 0; cut < cuts; cut++)
            {
                await using var proxy = new ConfirmationCutRelay(endpoint);
                var faulty = new RabbitConfirmedJournal(source, sourceBroker with
                {
                    Endpoints = [proxy.Endpoint],
                    AddressResolver = new AddressResolver(proxy.Endpoint)
                }, ids, authorities, budget);
                try
                {
                    await new PublishOutboxEvent(store, faulty).ExecuteAsync(eventId, default);
                    throw new InvalidOperationException("The relay recorded publication despite the lost confirmation.");
                }
                catch (Exception error) when (error is IOException or TimeoutException && proxy.Cut.IsCompletedSuccessfully)
                {
                    disconnects++;
                }
                if (await store.ReadPendingAsync(eventId, default) is null)
                    throw new InvalidOperationException("A disconnected event no longer appears pending.");
            }

            var replay = await AdmitAsync(index);
            if (!replay.IsReplay || replay.SubmissionId != admissions[index].SubmissionId)
                throw new InvalidOperationException("A mixed-load replay did not preserve the admission identity.");
            replayResponses++;
            try
            {
                if (await sourcePump.RunOnceAsync(1, default) != 1)
                    throw new InvalidOperationException("The relay did not commit exactly one event.");
            }
            catch (StreamRelayCapacityException) when (allowance == 2 && index == Events - 1)
            {
                capacityBlocked = true;
                if (!(await pending.ReadPendingIdsAsync(2, default)).SequenceEqual([eventId]))
                    throw new InvalidOperationException("Capacity exhaustion lost the final pending event.");
                try
                {
                    await rotation.SwitchAsync(customer, source, destination, destinationBroker, default);
                    throw new InvalidOperationException("Rotation continued with an event still pending.");
                }
                catch (SqlException error) when (error.Number == 51061) { }
                // This dedicated fixture has room to add the two missing slots. Keep the failed measurement explicit.
                await ExecuteBudgetUpdateAsync(db, incarnation);
                if (await sourcePump.RunOnceAsync(1, default) != 1)
                    throw new InvalidOperationException("The final event did not drain after fixture capacity recovery.");
            }
        }
        drainTimer.Stop();
        if (capacityBlocked != (allowance == 2) || disconnects != PlannedCuts
            || (await pending.ReadPendingIdsAsync(1, default)).Count != 0)
            throw new InvalidOperationException("The observed drain did not match the fault plan.");

        // The last barrier is at offset 2*Events on the dedicated source stream.
        foreach (var publication in envelopes)
        {
            var observed = await reader.ResolveAsync(source, incarnation, publication, 2 * Events, default);
            await RequirePositionAsync(db, publication.EventId, observed);
        }
        await using var query = new SqlCommand("""
            SELECT Reserved FROM integration.StreamRelayBudgets WHERE Incarnation = @incarnation;
            """, db);
        query.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = incarnation;
        var reserved = (int)(await query.ExecuteScalarAsync())!;
        if (reserved != 1 + 2 * (Events + PlannedCuts))
            throw new InvalidOperationException("The durable budget did not account for the observed attempts.");

        var switchTimer = Stopwatch.StartNew();
        await rotation.SwitchAsync(customer, source, destination, destinationBroker, default);
        switchTimer.Stop();
        var fresh = await AdmitAsync(Events);
        if (fresh.ErrorCode is not null || fresh.IsReplay || fresh.SubmissionId is null)
            throw new InvalidOperationException("New admission did not resume on the destination.");
        var destinationJournal = new RabbitConfirmedJournal(destination, destinationBroker, ids, authorities, budget);
        var destinationPump = new OutboxPump(destinationPending, new PublishOutboxEvent(store, destinationJournal));
        if (await destinationPump.RunOnceAsync(1, default) != 1 || (await pending.ReadPendingIdsAsync(1, default)).Count != 0)
            throw new InvalidOperationException("The verified destination failed to publish the next event.");

        Console.WriteLine(FormattableString.Invariant(
            $"ROTATION_LOAD configured_margin={allowance} events={Events} parts={acceptedParts} replays={replayResponses} cuts={disconnects} reserved_slots={reserved} replay_attempts={(reserved - 1) / 2 - Events} capacity_stop={(capacityBlocked ? 1 : 0)} admission_ms={admissionTimer.ElapsedMilliseconds} drain_ms={drainTimer.ElapsedMilliseconds} switch_ms={switchTimer.ElapsedMilliseconds}"));

        async Task<AdmissionResult> AdmitAsync(int index)
        {
            var key = $"load-{index}";
            var parts = index % 2 == 0 ? 1 : 3;
            var envelope = JsonSerializer.Serialize(Enumerable.Repeat(new { Encoding = 0, Payload = "414243" }, parts));
            return await admission.AdmitAsync(customer, "rotation-load", key, SHA256.HashData(Encoding.UTF8.GetBytes(key)),
                "+12025550123", envelope, "IRR", 10, 1, default);
        }

        async Task RequireAdmissionBlockedAsync(int index)
        {
            if ((await AdmitAsync(index)).ErrorCode != "publication_route_unavailable")
                throw new InvalidOperationException("Fresh admission consumed the planned replay margin.");
        }
    }

    private static async Task ExecuteBudgetUpdateAsync(SqlConnection db, Guid incarnation)
    {
        await using var command = new SqlCommand("""
            UPDATE integration.StreamRelayBudgets SET Capacity += 2 WHERE Incarnation = @incarnation;
            """, db);
        command.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = incarnation;
        if (await command.ExecuteNonQueryAsync() != 1)
            throw new InvalidOperationException("The test-only budget adjustment was not applied.");
    }

    private static async Task RequirePositionAsync(SqlConnection db, Guid id, JournalPosition expected)
    {
        await using var command = new SqlCommand("""
            SELECT c.StreamIncarnation, c.StreamPartition, c.StreamOffset
            FROM integration.PublicationConfirmations c
            JOIN integration.OutboxEvents o ON o.EventId = c.EventId AND o.PublishedAt = c.ConfirmedAt
            WHERE c.EventId = @event;
            """, db);
        command.Parameters.Add("@event", SqlDbType.UniqueIdentifier).Value = id;
        await using var row = await command.ExecuteReaderAsync();
        if (!await row.ReadAsync() || new JournalPosition(row.GetGuid(0), row.GetString(1), row.GetInt64(2)) != expected)
            throw new InvalidOperationException("SQL publication position did not match the unique event in the journal.");
    }
}
