using System.Data;
using System.Net.Http.Json;
using System.Net;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using RabbitMQ.Stream.Client;
using SmsGateway.Api;
using SmsGateway.Application;
using SmsGateway.Infrastructure;

internal static class Tx14OperationalByteTest
{
    public static async Task RunAsync(string connection, SqlConnection db, StreamSystem observation, string stream,
        Guid incarnation, StreamSystemConfig owner, IPEndPoint endpoint, TimeSpan timeout,
        Func<string, bool, string?, Task<AdmissionResult>> admit)
    {
        var path = Environment.GetEnvironmentVariable("TX14_RABBIT_STREAM_DATA")
            ?? throw new InvalidOperationException("Set TX14_RABBIT_STREAM_DATA to the local development Stream data directory.");
        const long floor = 2L * 1024 * 1024 * 1024;
        const int slot = 4096;
        const int attempt = 4 * slot;
        const int age = 5;
        var settings = new StorageByteBudgetSettings(stream, incarnation, path, 1_048_576, floor, slot, age);
        using var management = new HttpClient { BaseAddress = new Uri("http://127.0.0.1:15672/") };
        management.DefaultRequestHeaders.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue("Basic",
            Convert.ToBase64String(System.Text.Encoding.UTF8.GetBytes("guest:guest")));
        var monitor = new StorageByteMonitor(connection, settings, owner, management);
        var inactive = new ServiceCollection().AddTx14ByteMonitor(new ConfigurationBuilder().Build());
        if (inactive.Any(item => item.ServiceType == typeof(IHostedService)))
            throw new InvalidOperationException("The byte monitor was registered without explicit activation.");

        var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { DisableDefaults = true });
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["ConnectionStrings:SmsGateway"] = connection,
            ["Tx14Bytes:Enabled"] = "true",
            ["Tx14Bytes:ProducerName"] = stream,
            ["Tx14Bytes:Incarnation"] = incarnation.ToString(),
            ["Tx14Bytes:StreamDataRoot"] = path,
            ["Tx14Bytes:LimitBytes"] = "1048576",
            ["Tx14Bytes:MinDiskFreeBytes"] = "2147483648",
            ["Tx14Bytes:SlotBytes"] = "4096",
            ["Tx14Bytes:MaxAgeSeconds"] = "5",
            ["Tx14Bytes:IntervalSeconds"] = "1",
            ["Tx14Bytes:Port"] = endpoint.Port.ToString(System.Globalization.CultureInfo.InvariantCulture),
            ["Tx14Bytes:VirtualHost"] = owner.VirtualHost,
            ["Tx14Bytes:User"] = owner.UserName,
            ["Tx14Bytes:Password"] = owner.Password,
            ["Tx14Bytes:ManagementUser"] = "guest",
            ["Tx14Bytes:ManagementPassword"] = "guest"
        });
        builder.Services.AddTx14ByteMonitor(builder.Configuration);
        using (var host = builder.Build())
        using (var deadline = new CancellationTokenSource(timeout))
        {
            await host.StartAsync(deadline.Token);
            while (await ReadAvailableAsync(deadline.Token) is not > 3 * attempt)
                await Task.Delay(50, deadline.Token);
            await host.StopAsync(deadline.Token);
        }

        await using var policy = new SqlCommand(
            "UPDATE integration.StreamByteBudgets SET LimitBytes = @limit WHERE Incarnation = @incarnation;", db);
        policy.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = incarnation;
        policy.Parameters.Add("@limit", SqlDbType.BigInt).Value = 2_097_152;
        await policy.ExecuteNonQueryAsync();
        var incompatible = new StorageByteMonitor(connection, settings with { LimitBytes = 2_097_152 }, owner, management);
        try { await incompatible.RefreshAsync(default); throw new InvalidOperationException("Incompatible retention was accepted."); }
        catch (InvalidOperationException error) when (error.Message.Contains("effective RabbitMQ retention")) { }
        var mismatch = await admit("retention-mismatch", true, null);
        if (mismatch.ErrorCode != "publication_route_unavailable") throw new InvalidOperationException("Retention mismatch reopened admission.");
        policy.Parameters["@limit"].Value = settings.LimitBytes;
        await policy.ExecuteNonQueryAsync();
        await monitor.RefreshAsync(default);
        var pending = new SqlPendingOutbox(connection, stream);
        var store = new SqlPublicationStore(connection);
        var ids = new SqlPublishingIdStore(connection);
        var authorities = new SqlStreamPublisherAuthorityStore(connection);
        var budget = new SqlStreamRelayBudget(connection);
        var journal = new RabbitConfirmedJournal(stream, owner, ids, authorities, budget);
        var pump = new OutboxPump(pending, new PublishOutboxEvent(store, journal));
        var admitted = await admit("operational-byte-pending", false, null);
        if (admitted.SubmissionId is null || admitted.IsReplay)
            throw new InvalidOperationException("The fresh observation did not allow the fixture admission.");
        var id = (await pending.ReadPendingIdsAsync(2, default)).Single();
        var payload = await store.ReadPendingAsync(id, default)
            ?? throw new InvalidOperationException("The byte fixture event was not pending.");

        using (var deadline = new CancellationTokenSource(timeout))
        {
            while (await ReadAvailableAsync(deadline.Token) != 0)
                await Task.Delay(100, deadline.Token);
        }
        await RequireRefusedAsync("operational-byte-stale");
        try { await pump.RunOnceAsync(1, default); throw new InvalidOperationException("Stale byte data allowed a broker write."); }
        catch (StreamByteCapacityException) { }
        if (await observation.QuerySequence(stream, stream) != 0)
            throw new InvalidOperationException("The stale observation spent the pending publication.");

        // Artificial disk pressure uses the real local file measurement and bounds only the reported free bytes.
        await monitor.RefreshAsync(_ => floor + 2 * attempt, default);
        if (await ReadAvailableAsync(default) != 2 * attempt)
            throw new InvalidOperationException("The pressure fixture did not leave exactly one attempt and one replay.");
        await RequireRefusedAsync("operational-byte-pressure");

        await using (var proxy = new ConfirmationCutRelay(endpoint))
        {
            var faulted = new RabbitConfirmedJournal(stream, owner with
            {
                Endpoints = [proxy.Endpoint],
                AddressResolver = new AddressResolver(proxy.Endpoint)
            }, ids, authorities, budget);
            try
            {
                await new PublishOutboxEvent(store, faulted).ExecuteAsync(id, default);
                throw new InvalidOperationException("The byte fixture did not lose its broker confirmation.");
            }
            catch (Exception error) when (error is IOException or TimeoutException && proxy.Cut.IsCompletedSuccessfully) { }
        }
        if (await ReadAvailableAsync(default) != attempt || await store.ReadPendingAsync(id, default) is null)
            throw new InvalidOperationException("The failed first attempt did not preserve the reply-loss replay reserve.");
        var original = await StreamReplayCheck.ReadOffsetAsync(observation, stream, payload.Envelope, timeout);
        if (await pump.RunOnceAsync(1, default) != 1 || await pump.RunOnceAsync(1, default) != 0
            || await observation.QuerySequence(stream, stream) != 1 || await ReadPublishedOffsetAsync(id) != (long)original
            || await ReadAvailableAsync(default) != 0)
            throw new InvalidOperationException("The last reserved replay did not recover the one original publication.");
        await RequireRefusedAsync("operational-byte-at-limit");

        var consumer = new StorageJournalMaterializer(connection);
        var scope = new StorageContinuationScope(stream, incarnation, 1, (long)original);
        var priorCheckpoint = await observation.QueryOffset(StorageTransferPreflight.ConsumerReference, stream);
        try { await consumer.ContinueBatchAsync(scope, owner, default); throw new InvalidOperationException("Tracking spent reserved byte headroom."); }
        catch (StreamByteCapacityException) { }
        if (await observation.QueryOffset(StorageTransferPreflight.ConsumerReference, stream) != priorCheckpoint)
            throw new InvalidOperationException("Tracking moved while the byte gate was closed.");

        await monitor.RefreshAsync(default);
        if (await consumer.ContinueBatchAsync(scope, owner, default) != (long)original)
            throw new InvalidOperationException("Tracking did not resume after the pressure was removed.");
        var replay = await admit("operational-byte-pending", false, null);
        var fresh = await admit("operational-byte-recovered", false, null);
        if (!replay.IsReplay || replay.SubmissionId != admitted.SubmissionId || fresh.IsReplay || fresh.SubmissionId is null)
            throw new InvalidOperationException("Admission did not recover with its original replay identity.");
        Console.WriteLine(FormattableString.Invariant(
            $"TX14_OPERATIONAL_BYTES stale_refused pressure_refused attempt_bytes={attempt} recovered_offset={original} tracking_resumed admission_resumed"));

        async Task<long?> ReadAvailableAsync(CancellationToken token)
        {
            await using var read = new SqlCommand(
                "SELECT AvailableBytes FROM integration.StreamByteHeadroom(@incarnation, 1);", db);
            read.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = incarnation;
            return await read.ExecuteScalarAsync(token) as long?;
        }

        async Task<long?> ReadPublishedOffsetAsync(Guid eventId)
        {
            await using var read = new SqlCommand("""
                SELECT c.StreamOffset FROM integration.PublicationConfirmations c
                JOIN integration.OutboxEvents o ON o.EventId = c.EventId AND o.PublishedAt = c.ConfirmedAt
                WHERE c.EventId = @event AND c.StreamIncarnation = @incarnation;
                """, db);
            read.Parameters.Add("@event", SqlDbType.UniqueIdentifier).Value = eventId;
            read.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = incarnation;
            return await read.ExecuteScalarAsync() as long?;
        }

        async Task RequireRefusedAsync(string key)
        {
            var refused = await admit(key, true, null);
            if (refused.ErrorCode != "publication_route_unavailable" || refused.SubmissionId is not null)
                throw new InvalidOperationException("SQL admitted a fresh request while the byte gate was closed.");
        }
    }
}
