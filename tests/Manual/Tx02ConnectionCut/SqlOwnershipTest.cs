using System.Data;
using System.Net;
using System.Text;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using RabbitMQ.Stream.Client;
using SmsGateway.Api;
using SmsGateway.Application;
using SmsGateway.Infrastructure;

internal enum SqlOwnershipScenario
{
    WithoutBrokerFence,
    Fenced,
    Interrupted,
    Reconcile,
    Relay,
    RelaySqlCut,
    RelaySessionKill,
    RelayPostCommitKill
}

internal static class SqlOwnershipTest
{
    private const string LockUnavailable = "Producer is already owned by another session.";
    private const string EndOfStreamMarker = "tx02-fenced-replay-end";

    public static async Task RunAsync(StreamSystemConfig config, IPEndPoint endpoint, TimeSpan timeout,
        SqlOwnershipScenario scenario)
    {
        var connectionString = Environment.GetEnvironmentVariable("TX02_SQL_CONNECTION")
            ?? throw new InvalidOperationException("TX02_SQL_CONNECTION is required.");
        var database = new SqlConnectionStringBuilder(connectionString);
        if (!string.Equals(database.InitialCatalog, "SmsGatewayDB", StringComparison.OrdinalIgnoreCase))
            throw new InvalidOperationException("The ownership test requires the development database SmsGatewayDB.");

        var eventId = Guid.NewGuid();
        var payload = $"tx02-sql-ownership-test:{eventId:N}";
        var streamIncarnation = Guid.NewGuid();
        var producerName = $"tx02-ownership-{eventId:N}";
        var stream = $"smsgateway-{producerName}";
        var ownerApp = $"{producerName}-original";
        var ownerConnection = new SqlConnectionStringBuilder(connectionString)
        {
            ApplicationName = ownerApp,
            Pooling = false,
            ConnectRetryCount = 0
        };
        var originalIds = new SqlPublishingIdStore(ownerConnection.ConnectionString);
        var replacementIds = new SqlPublishingIdStore(connectionString);
        await using var control = new SqlConnection(connectionString);
        await control.OpenAsync();
        var direct = await StreamSystem.Create(config);
        await using var fence = scenario == SqlOwnershipScenario.WithoutBrokerFence
            ? null
            : new BrokerFenceFixture(config, endpoint, eventId, stream, timeout);

        try
        {
            await direct.CreateStream(new StreamSpec(stream));
            try
            {
                await SetupAsync(control, eventId, producerName, stream);
                if (fence is not null)
                {
                    await fence.RegisterAuthorityAsync(control, producerName);
                    await fence.ProvisionAsync();
                }
                if (scenario is SqlOwnershipScenario.Relay or SqlOwnershipScenario.RelaySqlCut
                    or SqlOwnershipScenario.RelaySessionKill or SqlOwnershipScenario.RelayPostCommitKill)
                {
                    await RunRelayAsync(connectionString, control, direct, fence!, eventId, producerName, stream,
                        streamIncarnation, timeout, scenario);
                    return;
                }
                var originalOwner = await originalIds.AcquireProducerAsync(producerName, default);
                var terminated = false;
                try
                {
                    var publishingId = (ulong)await originalIds.GetOrAllocateAsync(eventId, producerName, stream, default);
                    await using var relay = new ConfirmationCutRelay(endpoint, pauseConfirmation: true);
                    var originalConfig = fence?.OriginalConfig ?? config;
                    var original = await StreamSystem.Create(originalConfig with
                    {
                        Endpoints = [relay.Endpoint],
                        AddressResolver = new AddressResolver(relay.Endpoint)
                    });
                    try
                    {
                        var originalReceipt = NewReceipt();
                        var disconnected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                        var sender = await original.CreateRawProducer(NewProducer(stream, producerName, publishingId, originalReceipt) with
                        {
                            ConnectionClosedHandler = _ =>
                            {
                                disconnected.TrySetResult();
                                return Task.CompletedTask;
                            }
                        });
                        try
                        {
                            await sender.Send(publishingId, Encode(payload));
                            await relay.ConfirmationIntercepted.WaitAsync(timeout);
                            await RequireSecondOwnerBlockedAsync(replacementIds, producerName);

                            await TerminateOwnerAsync(control, ownerApp);
                            terminated = true;
                            await using var replacementOwner = await replacementIds.AcquireProducerAsync(producerName, default);
                            Console.WriteLine("SQL_SESSION_TERMINATED_REPLACEMENT_LOCK_ACQUIRED");

                            if (fence is not null)
                            {
                                // Keep the connection live while discarding its held confirm, so only the broker closes it.
                                relay.DiscardConfirmation();
                                if (scenario == SqlOwnershipScenario.Interrupted)
                                {
                                    await fence.AssertInterruptedHandoffStaysPendingAsync(connectionString, producerName);
                                    if (await sender.GetLastPublishingId().WaitAsync(timeout) != publishingId)
                                        throw new InvalidOperationException("The interrupted transfer changed the old broker connection.");
                                    await RequirePendingAsync(control, eventId);
                                    return;
                                }
                                await fence.TransferAsync(disconnected.Task, connectionString, producerName,
                                    reconcile: scenario == SqlOwnershipScenario.Reconcile);
                            }

                            var replayId = (ulong)await replacementIds.GetOrAllocateAsync(eventId, producerName, stream, default);
                            if (replayId != publishingId)
                                throw new InvalidOperationException("The new owner received a different publishing ID.");
                            ulong? originalOffset = fence is null
                                ? null
                                : await StreamReplayCheck.ReadOffsetAsync(direct, stream, payload, timeout);

                            var replacementReceipt = NewReceipt();
                            var markerReceipt = NewReceipt();
                            var replacementSystem = fence is null ? direct : await StreamSystem.Create(fence.ReplacementConfig);
                            IProducer? replacement = null;
                            try
                            {
                                var markerId = replayId + 1;
                                replacement = await replacementSystem.CreateRawProducer(new RawProducerConfig(stream)
                                {
                                    Reference = producerName,
                                    ConfirmHandler = result =>
                                    {
                                        if (result.PublishingId == replayId) replacementReceipt.TrySetResult(result);
                                        if (result.PublishingId == markerId) markerReceipt.TrySetResult(result);
                                    }
                                });
                                if (await replacement.GetLastPublishingId() != replayId)
                                    throw new InvalidOperationException("The broker did not record the original publish.");
                                await replacement.Send(replayId, Encode(payload));
                                await RequireConfirmationAsync(replacementReceipt.Task, timeout);
                                Console.WriteLine($"REPLACEMENT_REPLAY_CONFIRMED ID={replayId}");

                                if (fence is null)
                                {
                                    if (originalReceipt.Task.IsCompleted)
                                        throw new InvalidOperationException("The original result arrived before the relay released it.");
                                    relay.ReleaseConfirmation();
                                    await RequireConfirmationAsync(originalReceipt.Task, timeout);
                                    if (await sender.GetLastPublishingId().WaitAsync(timeout) != publishingId)
                                        throw new InvalidOperationException("The original broker connection could not read the publishing ID.");
                                    Console.WriteLine("ORIGINAL_OWNER_BROKER_CONNECTION_ALIVE_AFTER_SQL_HANDOFF");
                                }
                                else
                                {
                                    if (originalReceipt.Task.IsCompletedSuccessfully && originalReceipt.Task.Result.Code == ResponseCode.Ok)
                                        throw new InvalidOperationException("The original producer was unexpectedly confirmed.");
                                    await replacement.Send(markerId, new Message(Encoding.UTF8.GetBytes(EndOfStreamMarker)));
                                    await RequireConfirmationAsync(markerReceipt.Task, timeout);
                                    var replayOffset = await StreamReplayCheck.RequireSingleCopyAsync(direct, stream, payload, EndOfStreamMarker, timeout);
                                    if (replayOffset != originalOffset)
                                        throw new InvalidOperationException("Replay changed the observed journal offset.");
                                    await RequirePendingAsync(control, eventId);
                                    await VerifyPublicationEvidenceAsync(control, connectionString, eventId,
                                        new JournalPosition(streamIncarnation, stream, checked((long)replayOffset)));
                                    Console.WriteLine("FENCED_REPLAY_SINGLE_COPY_VERIFIED");
                                }
                            }
                            finally
                            {
                                try
                                {
                                    if (replacement is not null)
                                        await replacement.Close();
                                }
                                finally
                                {
                                    if (fence is not null)
                                        await replacementSystem.Close();
                                }
                            }

                            if (fence is null)
                            {
                                await RequirePendingAsync(control, eventId);
                                Console.WriteLine("OUTBOX_STILL_PENDING");
                            }
                        }
                        finally
                        {
                            relay.ReleaseConfirmation();
                            await sender.Close();
                        }
                    }
                    finally { await original.Close(); }
                }
                finally
                {
                    try { await originalOwner.DisposeAsync(); }
                    catch (SqlException error) when (terminated && (error.Number == 0 || error.Class >= 20))
                    {
                        Console.WriteLine("TERMINATED_OWNER_SQL_CONNECTION_CLOSED");
                    }
                }
            }
            finally
            {
                try { await CleanupAsync(control, eventId, producerName); }
                finally { await direct.DeleteStream(stream); }
            }
        }
        finally { await direct.Close(); }
    }

    private static async Task RequireSecondOwnerBlockedAsync(SqlPublishingIdStore ids, string producerName)
    {
        try
        {
            await using var unexpectedOwner = await ids.AcquireProducerAsync(producerName, default);
        }
        catch (InvalidOperationException error) when (error.Message == LockUnavailable)
        {
            Console.WriteLine("SECOND_OWNER_BLOCKED_BEFORE_SQL_CUT");
            return;
        }
        throw new InvalidOperationException("The replacement acquired the lock before the original SQL session was cut.");
    }

    private static async Task TerminateOwnerAsync(SqlConnection control, string ownerApp)
    {
        // Only the single non-pooled session of this run, holding an application lock in this database, can be targeted.
        await using var command = new SqlCommand("""
            DECLARE @targets TABLE (SessionId smallint PRIMARY KEY);
            INSERT @targets
            SELECT s.session_id
            FROM sys.dm_exec_sessions s
            WHERE s.program_name = @ownerApp AND s.is_user_process = 1 AND s.session_id <> @@SPID
              AND s.database_id = DB_ID()
              AND EXISTS (
                  SELECT 1 FROM sys.dm_tran_locks l
                  WHERE l.request_session_id = s.session_id AND l.resource_type = 'APPLICATION'
                    AND l.resource_database_id = DB_ID() AND l.request_status = 'GRANT'
              );
            IF (SELECT COUNT(*) FROM @targets) <> 1
                THROW 51000, 'Expected exactly one test owner session', 1;
            DECLARE @kill nvarchar(24) = (
                SELECT N'KILL ' + CONVERT(nvarchar(6), SessionId) FROM @targets
            );
            EXEC sys.sp_executesql @kill;
            """, control);
        command.Parameters.Add("@ownerApp", SqlDbType.NVarChar, 128).Value = ownerApp;
        await command.ExecuteNonQueryAsync();
    }

    private static async Task SetupAsync(SqlConnection control, Guid eventId, string producerName, string stream)
    {
        await using var command = new SqlCommand("""
            INSERT integration.OutboxEvents(EventId, SubmissionId, EventType, SchemaVersion, Payload, CreatedAt, PublishedAt)
            SELECT TOP (1) @eventId, Id, 'AdmissionRecorded', 1, 0x7B7D, SYSUTCDATETIME(), NULL
            FROM messaging.Submissions s
            WHERE EXISTS (SELECT 1 FROM messaging.AdmissionReservations r WHERE r.SubmissionId = s.Id)
            ORDER BY Id;
            IF @@ROWCOUNT <> 1 THROW 51000, 'A development submission is required', 1;
            INSERT integration.StreamProducers(ProducerName, StreamName, NextPublishingId)
            VALUES (@producer, @stream, 1);
            """, control);
        command.Parameters.Add("@eventId", SqlDbType.UniqueIdentifier).Value = eventId;
        command.Parameters.Add("@producer", SqlDbType.NVarChar, 128).Value = producerName;
        command.Parameters.Add("@stream", SqlDbType.NVarChar, 128).Value = stream;
        await command.ExecuteNonQueryAsync();
    }

    private static async Task RequirePendingAsync(SqlConnection control, Guid eventId)
    {
        await using var command = new SqlCommand("""
            SELECT COUNT(*) FROM integration.OutboxEvents WHERE EventId = @eventId AND PublishedAt IS NULL;
            """, control);
        command.Parameters.Add("@eventId", SqlDbType.UniqueIdentifier).Value = eventId;
        if (await command.ExecuteScalarAsync() is not 1)
            throw new InvalidOperationException("The test Outbox event was expected to remain pending.");
    }

    private static async Task CleanupAsync(SqlConnection control, Guid eventId, string producerName)
    {
        await using var command = new SqlCommand("""
            DELETE b FROM integration.StreamRelayBudgets b
                JOIN integration.StreamIncarnations i ON i.Incarnation = b.Incarnation WHERE i.ProducerName = @producer;
            DELETE integration.StreamRelayAssignments WHERE ProducerName = @producer;
            DELETE integration.StreamPublisherHandoffs WHERE ProducerName = @producer;
            DELETE integration.StreamIncarnations WHERE ProducerName = @producer;
            DELETE integration.StreamPublisherAuthorities WHERE ProducerName = @producer;
            DELETE integration.StreamPublishingIds WHERE EventId = @eventId;
            DELETE integration.PublicationConfirmations WHERE EventId = @eventId;
            DELETE integration.OutboxEvents WHERE EventId = @eventId;
            DELETE integration.StreamProducers WHERE ProducerName = @producer;
            """, control);
        command.Parameters.Add("@eventId", SqlDbType.UniqueIdentifier).Value = eventId;
        command.Parameters.Add("@producer", SqlDbType.NVarChar, 128).Value = producerName;
        await command.ExecuteNonQueryAsync();
    }

    private static async Task RunRelayAsync(string connectionString, SqlConnection control, StreamSystem direct,
        BrokerFenceFixture fence, Guid eventId, string producer, string stream, Guid incarnation, TimeSpan timeout,
        SqlOwnershipScenario scenario)
    {
        var authorities = new SqlStreamPublisherAuthorityStore(connectionString);
        var store = new SqlPublicationStore(connectionString);
        var ids = new SqlPublishingIdStore(connectionString);
        var journal = new RabbitConfirmedJournal(producer, fence.OriginalConfig, ids, authorities,
            new SqlStreamRelayBudget(connectionString));
        var pump = new OutboxPump(new SingleEvent(eventId), new PublishOutboxEvent(store, journal));
        try
        {
            await pump.RunOnceAsync(1, default);
            throw new InvalidOperationException("The relay accepted an unregistered stream.");
        }
        catch (InvalidOperationException error) when (error.Message == "The publisher has no active, registered stream incarnation.") { }
        await RequirePendingAsync(control, eventId);

        var confirmation = NewReceipt();
        var setup = await direct.CreateRawProducer(NewProducer(stream, "setup", 1, confirmation));
        try
        {
            await setup.Send(1, new Message(StreamEventPositionReader.EncodeIncarnationMarker(incarnation)));
            await RequireConfirmationAsync(confirmation.Task, timeout);
        }
        finally { await setup.Close(); }
        await authorities.RegisterIncarnationAsync(producer, incarnation, default);
        await using var provision = new SqlCommand("""
            INSERT integration.StreamRelayAssignments VALUES (@event, @producer);
            INSERT integration.StreamRelayBudgets (Incarnation, Capacity) VALUES (@incarnation, 5);
            """, control);
        provision.Parameters.Add("@event", SqlDbType.UniqueIdentifier).Value = eventId;
        provision.Parameters.Add("@producer", SqlDbType.NVarChar, 128).Value = producer;
        provision.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = incarnation;
        await provision.ExecuteNonQueryAsync();

        if (scenario == SqlOwnershipScenario.RelayPostCommitKill)
        {
            await PostCommitSessionKillTest.RunAsync(connectionString, control, direct, store, journal,
                eventId, producer, stream, incarnation, timeout);
            return;
        }

        // The SQL-cut mode denies only this test client's confirmation connection after a real broker append.
        var pending = await store.ReadPendingAsync(eventId, default)
            ?? throw new InvalidOperationException("The synthetic event is not available to the relay.");
        JournalPosition first;
        if (scenario is SqlOwnershipScenario.RelaySqlCut or SqlOwnershipScenario.RelaySessionKill)
        {
            IPublicationStore unavailable;
            if (scenario == SqlOwnershipScenario.RelaySessionKill)
            {
                unavailable = new SessionKillPublicationStore(connectionString, timeout);
            }
            else
            {
                var unreachable = new SqlConnectionStringBuilder(connectionString)
                {
                    DataSource = "127.0.0.1,1",
                    ConnectTimeout = 1,
                    ConnectRetryCount = 0,
                    Pooling = false
                };
                unavailable = new SqlPublicationStore(unreachable.ConnectionString);
            }
            var cutStore = new SqlCutPublicationStore(store, unavailable);
            var cutPump = new OutboxPump(new SingleEvent(eventId), new PublishOutboxEvent(cutStore, journal));
            try
            {
                await cutPump.RunOnceAsync(1, default);
                throw new InvalidOperationException("The SQL-cut relay unexpectedly committed confirmation.");
            }
            catch (SqlException) when (cutStore.ConfirmAttempted) { }
            first = await new StreamEventPositionReader(direct).ResolveAsync(stream, incarnation, pending, 2, default);
        }
        else
        {
            // Simulate process loss after append but before committing SQL publication evidence.
            first = await journal.AppendConfirmedAsync(pending, default);
        }
        if (first != new JournalPosition(incarnation, stream, 1))
            throw new InvalidOperationException("The relay recovered the wrong journal location.");
        await RequirePendingAsync(control, eventId);
        await using (var beforeRecovery = new SqlCommand("""
            SELECT COUNT(*) FROM integration.PublicationConfirmations WHERE EventId = @event;
            """, control))
        {
            beforeRecovery.Parameters.Add("@event", SqlDbType.UniqueIdentifier).Value = eventId;
            if (await beforeRecovery.ExecuteScalarAsync() is not 0)
                throw new InvalidOperationException("SQL committed publication evidence before recovery.");
        }
        await using (var attemptBudget = new SqlCommand("""
            SELECT Reserved FROM integration.StreamRelayBudgets WHERE Incarnation = @incarnation;
            """, control))
        {
            attemptBudget.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = incarnation;
            if (await attemptBudget.ExecuteScalarAsync() is not 3)
                throw new InvalidOperationException("The first broker attempt was not reserved before recovery.");
        }
        var next = Guid.NewGuid();
        var other = Guid.NewGuid();
        var otherScope = Guid.NewGuid();
        await using var scope = new SqlCommand { Connection = control };
        scope.Parameters.Add("@event", SqlDbType.UniqueIdentifier).Value = eventId;
        scope.Parameters.Add("@next", SqlDbType.UniqueIdentifier).Value = next;
        scope.Parameters.Add("@other", SqlDbType.UniqueIdentifier).Value = other;
        scope.Parameters.Add("@scope", SqlDbType.UniqueIdentifier).Value = otherScope;
        scope.Parameters.Add("@producer", SqlDbType.NVarChar, 128).Value = producer;
        scope.Parameters.Add("@foreign", SqlDbType.NVarChar, 128).Value = producer + "-other";
        scope.Parameters.Add("@foreignStream", SqlDbType.NVarChar, 128).Value = stream + "-other";
        try
        {
            scope.CommandText = """
                INSERT integration.StreamProducers VALUES (@foreign, @foreignStream, 1);
                INSERT integration.StreamPublisherAuthorities (ProducerName, StreamName, VirtualHost, ScopeId, Generation)
                    VALUES (@foreign, @foreignStream, '/', @scope, 1);
                INSERT integration.OutboxEvents(EventId, SubmissionId, EventType, SchemaVersion, Payload, CreatedAt, PublishedAt)
                    SELECT v.Id, SubmissionId, EventType, SchemaVersion, Payload, SYSUTCDATETIME(), NULL
                    FROM integration.OutboxEvents CROSS JOIN (VALUES (@next),(@other)) v(Id) WHERE EventId = @event;
                INSERT integration.StreamRelayAssignments VALUES (@next, @producer), (@other, @foreign);
                """;
            await scope.ExecuteNonQueryAsync();
            var selected = await new SqlPendingOutbox(connectionString, producer).ReadPendingIdsAsync(10, default);
            if (!selected.SequenceEqual([eventId, next]))
                throw new InvalidOperationException("The relay selected out-of-scope events or missed the pending retry.");

            var disabled = new ServiceCollection();
            disabled.AddTx02Relay(new ConfigurationBuilder().Build());
            if (disabled.Any(service => service.ServiceType == typeof(IHostedService)))
                throw new InvalidOperationException("The relay was registered without explicit opt-in.");

            var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
            {
                EnvironmentName = Environments.Development
            });
            builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["ConnectionStrings:SmsGateway"] = connectionString,
                ["Tx02:Enabled"] = "true",
                ["Tx02:ProducerName"] = producer,
                ["Tx02:Host"] = "127.0.0.1",
                ["Tx02:User"] = fence.OriginalConfig.UserName,
                ["Tx02:Password"] = fence.OriginalConfig.Password,
                ["Tx02:VirtualHost"] = "/"
            });
            builder.Services.AddTx02Relay(builder.Configuration);
            using var host = builder.Build();
            await host.StartAsync();
            try
            {
                var worker = host.Services.GetServices<IHostedService>().OfType<BackgroundService>().Single();
                await worker.ExecuteTask!.WaitAsync(timeout);
            }
            finally { await host.StopAsync(); }

            if (await store.ReadPendingAsync(eventId, default) is not null)
                throw new InvalidOperationException("The hosted relay left the replayed event pending.");
            if (await new StreamEventPositionReader(direct).ResolveAsync(stream, incarnation, pending, 3, default) != first)
                throw new InvalidOperationException("The replay changed the unique journal position.");
            await RequirePendingAsync(control, next);
            await RequirePendingAsync(control, other);
            scope.CommandText = """
                SELECT COUNT(*) FROM integration.StreamPublishingIds WHERE EventId IN (@next, @other);
                """;
            if (await scope.ExecuteScalarAsync() is not 0)
                throw new InvalidOperationException("The relay allocated an ID after the budget was exhausted or outside its scope.");
            await using var usedBudget = new SqlCommand("""
                SELECT Reserved FROM integration.StreamRelayBudgets WHERE Incarnation = @incarnation;
                """, control);
            usedBudget.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = incarnation;
            if (await usedBudget.ExecuteScalarAsync() is not 5)
                throw new InvalidOperationException("The durable journal budget did not account for both attempts.");
            await VerifyPublicationEvidenceAsync(control, connectionString, eventId, first);
            if (scenario == SqlOwnershipScenario.RelaySqlCut)
                Console.WriteLine("SQL_CONFIRMATION_CONNECTION_CUT_OUTBOX_RECOVERED_NO_DUPLICATE");
            if (scenario == SqlOwnershipScenario.RelaySessionKill)
                Console.WriteLine("SQL_CONFIRMATION_SESSION_KILLED_OUTBOX_RECOVERED_NO_DUPLICATE");
            Console.WriteLine("HOSTED_RELAY_SCOPED_REPLAY_COMMITTED_CAPACITY_STOPPED_OTHER_OWNER_UNTOUCHED");
        }
        finally
        {
            scope.CommandText = """
                DELETE integration.StreamRelayAssignments WHERE EventId IN (@next, @other);
                DELETE integration.StreamPublishingIds WHERE EventId IN (@next, @other);
                DELETE integration.PublicationConfirmations WHERE EventId IN (@next, @other);
                DELETE integration.OutboxEvents WHERE EventId IN (@next, @other);
                DELETE integration.StreamPublisherAuthorities WHERE ProducerName = @foreign;
                DELETE integration.StreamProducers WHERE ProducerName = @foreign;
                """;
            await scope.ExecuteNonQueryAsync();
        }
    }

    private sealed class SingleEvent(Guid eventId) : IPendingOutbox
    {
        public Task<IReadOnlyList<Guid>> ReadPendingIdsAsync(int limit, CancellationToken token) =>
            Task.FromResult<IReadOnlyList<Guid>>([eventId]);
    }

    private sealed class SqlCutPublicationStore(IPublicationStore readable, IPublicationStore unavailable)
        : IPublicationStore
    {
        public bool ConfirmAttempted { get; private set; }
        public Task<PublicationEvent?> ReadPendingAsync(Guid eventId, CancellationToken token) =>
            readable.ReadPendingAsync(eventId, token);
        public Task ConfirmAsync(Guid eventId, JournalPosition position, CancellationToken token)
        {
            ConfirmAttempted = true;
            return unavailable.ConfirmAsync(eventId, position, token);
        }
    }

    private static TaskCompletionSource<Confirmation> NewReceipt() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static RawProducerConfig NewProducer(string stream, string name, ulong id,
        TaskCompletionSource<Confirmation> receipt) => new(stream)
    {
        Reference = name,
        ConfirmHandler = result =>
        {
            if (result.PublishingId == id)
                receipt.TrySetResult(result);
        }
    };

    private static Message Encode(string payload) => new(Encoding.UTF8.GetBytes(payload));

    private static async Task VerifyPublicationEvidenceAsync(SqlConnection control, string connectionString,
        Guid eventId, JournalPosition position)
    {
        var store = new SqlPublicationStore(connectionString);
        await store.ConfirmAsync(eventId, position, default);
        await store.ConfirmAsync(eventId, position, default);
        try
        {
            await store.ConfirmAsync(eventId, position with { Offset = position.Offset + 1 }, default);
            throw new InvalidOperationException("SQL accepted conflicting journal evidence.");
        }
        catch (SqlException error) when (error.Number == 51031) { }

        await using var command = new SqlCommand("""
            SELECT COUNT(*) FROM integration.PublicationConfirmations confirmation
            JOIN integration.OutboxEvents outbox ON outbox.EventId = confirmation.EventId
            WHERE confirmation.EventId = @eventId AND outbox.PublishedAt = confirmation.ConfirmedAt
              AND confirmation.StreamIncarnation = @incarnation AND confirmation.StreamPartition = @stream
              AND confirmation.StreamOffset = @offset;
            """, control);
        command.Parameters.Add("@eventId", SqlDbType.UniqueIdentifier).Value = eventId;
        command.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = position.Incarnation;
        command.Parameters.Add("@stream", SqlDbType.NVarChar, 128).Value = position.Partition;
        command.Parameters.Add("@offset", SqlDbType.BigInt).Value = position.Offset;
        if (await command.ExecuteScalarAsync() is not 1)
            throw new InvalidOperationException("SQL did not retain the exact journal position and publication time.");
        Console.WriteLine($"ACTUAL_JOURNAL_OFFSET_PERSISTED OFFSET={position.Offset} CONFLICT_REJECTED");
    }

    private static async Task RequireConfirmationAsync(Task<Confirmation> receipt, TimeSpan timeout)
    {
        var result = await receipt.WaitAsync(timeout);
        if (result.Code != ResponseCode.Ok)
            throw new InvalidOperationException($"Expected broker confirmation, received {result.Code}.");
    }
}
