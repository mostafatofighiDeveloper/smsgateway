using System.Data;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitMQ.Stream.Client;
using SmsGateway.Api;
using SmsGateway.Application;
using SmsGateway.Infrastructure;

internal static class StreamRotationTest
{
    public static async Task RunAsync(StreamSystemConfig config, IPEndPoint endpoint, TimeSpan timeout,
        int? replayAllowance, bool tx14 = false, bool verifyDestination = false, bool dirtyTail = false, bool secondTransfer = false,
        bool legacyHistory = false, bool physicalBudget = false, string? byteScenario = null)
    {
        var connection = Environment.GetEnvironmentVariable("TX02_SQL_CONNECTION")
            ?? throw new InvalidOperationException("TX02_SQL_CONNECTION is required.");
        if (!new SqlConnectionStringBuilder(connection).InitialCatalog.Equals("SmsGatewayDB", StringComparison.OrdinalIgnoreCase))
            throw new InvalidOperationException("The rotation test requires SmsGatewayDB.");

        var id = Guid.NewGuid().ToString("N");
        var source = "rotate-old-" + id;
        var next = "rotate-new-" + id;
        var sourceScope = Guid.NewGuid();
        var nextScope = Guid.NewGuid();
        var sourceIncarnation = Guid.NewGuid();
        var nextIncarnation = Guid.NewGuid();
        await using var oldOwner = new BrokerFenceFixture(config, endpoint, sourceScope, source, timeout);
        await using var newOwner = new BrokerFenceFixture(config, endpoint, nextScope, next, timeout);
        await using var db = new SqlConnection(connection);
        await db.OpenAsync();
        var authorities = new SqlStreamPublisherAuthorityStore(connection);
        var sourceCapacity = replayAllowance is int allowance ? 1 + 2 * (StreamRotationLoadTest.Events + allowance) : 5;
        await ProvisionSqlAsync(db, oldOwner, authorities, source, sourceIncarnation,
            capacity: sourceCapacity, replayAllowance: replayAllowance ?? 1);
        await ProvisionSqlAsync(db, newOwner, authorities, next, nextIncarnation, capacity: byteScenario is null ? 50 : 200);
        var destinationSpec = byteScenario switch
        {
            null => new StreamSpec(next),
            "--tx14-byte-operational" => new StreamSpec(next) { MaxLengthBytes = 1_048_576 },
            _ => Tx14ByteCapacityTest.CreateSpec(next, byteScenario)
        };

        await using var setup = new SqlCommand("""
            INSERT customer.Tenants(Code, DisplayName) VALUES (@producer, N'TX02 rotation fixture');
            DECLARE @tenant bigint = SCOPE_IDENTITY();
            INSERT customer.Customers(TenantId, Code) VALUES (@tenant, @producer);
            DECLARE @customer bigint = SCOPE_IDENTITY();
            INSERT customer.AdmissionCredit VALUES (@customer, 'IRR', 10000);
            INSERT integration.AdmissionPublisherRoutes (CustomerId, ProducerName) VALUES (@customer, @producer);
            SELECT @customer;
            """, db);
        setup.Parameters.Add("@producer", SqlDbType.NVarChar, 128).Value = source;
        var customer = (long)(await setup.ExecuteScalarAsync())!;
        var system = await StreamSystem.Create(config);
        try
        {
            await system.CreateStream(new StreamSpec(source));
            await system.CreateStream(destinationSpec);
            try
            {
                await WriteMarkerAsync(system, source, sourceIncarnation, timeout);
                await WriteMarkerAsync(system, next, Guid.NewGuid(), timeout);
                await oldOwner.ProvisionAsync();
                await newOwner.ProvisionAsync();
                var rotation = new StreamRouteRotation(connection);
                try
                {
                    await rotation.SwitchAsync(customer, source, next, newOwner.OriginalConfig, default);
                    throw new InvalidOperationException("The rotation accepted the wrong destination incarnation.");
                }
                catch (InvalidDataException error) when (error.Message.Contains("incarnation", StringComparison.Ordinal)) { }

                await system.DeleteStream(next);
                await system.CreateStream(destinationSpec);
                await WriteMarkerAsync(system, next, nextIncarnation, timeout);
                if (replayAllowance is int margin)
                {
                    await StreamRotationLoadTest.RunAsync(connection, db, system, customer, source, next,
                        sourceIncarnation, oldOwner.OriginalConfig, newOwner.OriginalConfig, endpoint, margin);
                    return;
                }
                var admission = new SqlAdmission(connection);
                var old = await AdmitAsync("old");
                await RequirePausedAsync(); // Capacity guard rejects new work before an operator pauses the route.
                var oldPending = new SqlPendingOutbox(connection, source);
                var newPending = new SqlPendingOutbox(connection, next);
                var oldEvent = (await oldPending.ReadPendingIdsAsync(10, default)).Single();
                var store = new SqlPublicationStore(connection);
                var ids = new SqlPublishingIdStore(connection);
                var budget = new SqlStreamRelayBudget(connection);
                var oldJournal = new RabbitConfirmedJournal(source, oldOwner.OriginalConfig, ids, authorities, budget);
                var newJournal = new RabbitConfirmedJournal(next, newOwner.OriginalConfig, ids, authorities, budget);
                var eventBeforeTransfer = await store.ReadPendingAsync(oldEvent, default)
                    ?? throw new InvalidOperationException("The old event is absent.");
                var initialPosition = await oldJournal.AppendConfirmedAsync(eventBeforeTransfer, default);
                var preflight = new StorageTransferPreflight(connection, oldOwner.BrokerHandoff);
                if (tx14)
                    await RejectPreflightAsync(() => preflight.CheckAsync(source, 1, initialPosition.Offset,
                        oldOwner.ReplacementConfig, default), 51063);
                try
                {
                    await rotation.SwitchAsync(customer, source, next, newOwner.OriginalConfig, default);
                    throw new InvalidOperationException("Rotation was allowed before pausing admission.");
                }
                catch (SqlException error) when (error.Number == 51063) { }
                await rotation.PauseAsync(customer, source, default);
                // Recreate the control object to verify the pause is held in SQL rather than process memory.
                rotation = new StreamRouteRotation(connection);
                await rotation.PauseAsync(customer, source, default);
                if (tx14)
                {
                    await using var headroom = new SqlCommand("""
                        UPDATE integration.StreamRelayBudgets SET Capacity = 15 WHERE Incarnation = @incarnation;
                        """, db);
                    headroom.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = sourceIncarnation;
                    await headroom.ExecuteNonQueryAsync();
                }
                var pausedReplay = await AdmitAsync("old");
                if (!pausedReplay.IsReplay || pausedReplay.SubmissionId != old.SubmissionId)
                    throw new InvalidOperationException("Pausing admission changed the existing idempotency outcome.");
                await RequirePausedAsync();
                if (tx14)
                    await RejectPreflightAsync(() => preflight.CheckAsync(source, 1, initialPosition.Offset,
                        oldOwner.ReplacementConfig, default), 51061);
                try
                {
                    await rotation.SwitchAsync(customer, source, next, newOwner.OriginalConfig, default);
                    throw new InvalidOperationException("The rotation moved past an unconfirmed event.");
                }
                catch (SqlException error) when (error.Number == 51061) { }
                await RequirePausedAsync();
                if (!(await oldPending.ReadPendingIdsAsync(10, default)).SequenceEqual([oldEvent])
                    || (await newPending.ReadPendingIdsAsync(10, default)).Count != 0)
                    throw new InvalidOperationException("Rotation changed the old, pending assignment.");

                var oldPump = new OutboxPump(oldPending, new PublishOutboxEvent(store, oldJournal));
                if (await oldPump.RunOnceAsync(1, default) != 1)
                    throw new InvalidOperationException("The original stream could not drain its event.");
                await RequirePositionAsync(db, oldEvent, initialPosition);
                if (tx14)
                {
                    await RejectPreflightAsync(() => preflight.CheckAsync(source, 1, initialPosition.Offset,
                        oldOwner.ReplacementConfig, default));
                    var original = await StreamSystem.Create(oldOwner.OriginalConfig);
                    var disconnected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    try
                    {
                        await original.CreateRawProducer(new RawProducerConfig(source)
                        {
                            ConnectionClosedHandler = _ => { disconnected.TrySetResult(); return Task.CompletedTask; }
                        });
                        await oldOwner.TransferAsync(disconnected.Task, connection, source, reconcile: false);
                    }
                    finally { await original.Close(); }
                    await RejectPreflightAsync(() => preflight.CheckAsync(source, 1, initialPosition.Offset + 1,
                        oldOwner.ReplacementConfig, default));
                    await using (var drift = new SqlCommand("""
                        UPDATE integration.PublicationConfirmations SET StreamOffset = @offset WHERE EventId = @event;
                        """, db))
                    {
                        drift.Parameters.Add("@event", SqlDbType.UniqueIdentifier).Value = oldEvent;
                        drift.Parameters.Add("@offset", SqlDbType.BigInt).Value = initialPosition.Offset + 1;
                        await drift.ExecuteNonQueryAsync();
                        try
                        {
                            await preflight.CheckAsync(source, 1, initialPosition.Offset + 1, oldOwner.ReplacementConfig, default);
                            throw new InvalidOperationException("TX14 accepted divergent broker and SQL offsets.");
                        }
                        catch (InvalidDataException) { }
                        finally
                        {
                            drift.Parameters["@offset"].Value = initialPosition.Offset;
                            await drift.ExecuteNonQueryAsync();
                        }
                    }
                    var evidence = await preflight.CheckAsync(source, 1, initialPosition.Offset, oldOwner.ReplacementConfig, default);
                    if (evidence != new StorageTransferEvidence(sourceIncarnation, 2, 1, initialPosition.Offset, 1))
                        throw new InvalidOperationException("Unexpected TX14 evidence.");
                    await RequirePausedAsync();
                    Console.WriteLine("TX14_ADMISSION_PAUSED_OLD_OWNER_FENCED_WATERMARK_MATCHED_NO_CUTOVER");
                    if (verifyDestination)
                        await CheckDestinationAsync();
                    return;

                    async Task CheckDestinationAsync()
                    {
                        Task<StorageTransferEvidence> SwitchAsync(CancellationToken token = default) =>
                            preflight.VerifyAndSwitchAsync(customer, source, 1, initialPosition.Offset,
                                oldOwner.ReplacementConfig, next, newOwner.OriginalConfig, token);

                        try
                        {
                            await rotation.SwitchAsync(customer, source, next, newOwner.OriginalConfig, default);
                            throw new InvalidOperationException("Ordinary rotation bypassed TX14.");
                        }
                        catch (SqlException error) when (error.Number == 51064) { }
                        try { await SwitchAsync(); throw new InvalidOperationException("A writable destination was accepted."); }
                        catch (InvalidOperationException error) when (error.Message.Contains("must be read-only", StringComparison.Ordinal)) { }
                        await RequirePausedAsync();
                        await newOwner.SealDestinationAsync();
                        using (var limit = new CancellationTokenSource(TimeSpan.FromSeconds(4)))
                        {
                            try { await SwitchAsync(limit.Token); throw new InvalidOperationException("Missing history was accepted."); }
                            catch (OperationCanceledException) when (limit.IsCancellationRequested) { }
                        }
                        await RequirePausedAsync();

                        await PublishFixtureAsync(Encoding.UTF8.GetBytes("""{"eventId":"different"}"""));
                        try { await SwitchAsync(); throw new InvalidOperationException("Divergent history was accepted."); }
                        catch (InvalidDataException) { }
                        await RequirePausedAsync();

                        var materializer = new StorageJournalMaterializer(connection);
                        try
                        {
                            await materializer.MaterializeBatchAsync(next, newOwner.OriginalConfig, initialPosition.Offset, default);
                            throw new InvalidOperationException("An invalid journal entry was materialized.");
                        }
                        catch (InvalidDataException) { }
                        if (await system.TryQueryOffset(StorageTransferPreflight.ConsumerReference, next) is not null)
                            throw new InvalidOperationException("An invalid batch advanced RabbitMQ.");
                        await using (var check = new SqlCommand("""
                            SELECT COUNT(*) FROM integration.StorageConsumerCheckpoints WHERE Incarnation = @incarnation;
                            """, db))
                        {
                            check.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = nextIncarnation;
                            if ((int)(await check.ExecuteScalarAsync())! != 0)
                                throw new InvalidOperationException("An invalid batch advanced SQL.");
                        }

                        await system.DeleteStream(next);
                        await system.CreateStream(destinationSpec);
                        await WriteMarkerAsync(system, next, nextIncarnation, timeout);
                        var disabled = new ServiceCollection().AddTx14Materializer(new ConfigurationBuilder().Build());
                        if (disabled.Any(service => service.ServiceType == typeof(IHostedService)))
                            throw new InvalidOperationException("TX14 registered without explicit activation.");

                        using (var stopping = CreateHost(initialPosition.Offset, nextIncarnation))
                        using (var deadline = new CancellationTokenSource(timeout))
                        {
                            await stopping.StartAsync(deadline.Token);
                            var worker = stopping.Services.GetServices<IHostedService>().OfType<BackgroundService>().Single();
                            await using var owned = new SqlCommand("""
                                SELECT APPLOCK_TEST('public', @resource, 'Exclusive', 'Session');
                                """, db);
                            owned.Parameters.Add("@resource", SqlDbType.NVarChar, 255).Value = "tx02-producer:" + next;
                            while (Equals(await owned.ExecuteScalarAsync(deadline.Token), 1))
                                await Task.Delay(25, deadline.Token);
                            if (worker.ExecuteTask!.IsCompleted)
                                throw new InvalidOperationException("The worker stopped before host shutdown.");
                            await stopping.StopAsync(deadline.Token);
                            await worker.ExecuteTask.WaitAsync(deadline.Token);
                            if (!Equals(await owned.ExecuteScalarAsync(deadline.Token), 1))
                                throw new InvalidOperationException("Stopping the host leaked the owner lock.");
                        }
                        if (await system.TryQueryOffset(StorageTransferPreflight.ConsumerReference, next) is not null)
                            throw new InvalidOperationException("Stopping an incomplete batch advanced RabbitMQ.");
                        Console.WriteLine("TX14_DEFAULT_OFF_AND_HOST_STOP_RELEASED_OWNER_LOCK");

                        await PublishFixtureAsync(Encoding.UTF8.GetBytes(eventBeforeTransfer.Envelope));
                        await PublishFixtureAsync(StreamEventPositionReader.EncodeLookupBarrier(Guid.NewGuid()));
                        await materializer.MaterializeBatchAsync(next, newOwner.OriginalConfig, 0, default);
                        await RunHostToCompletionAsync(initialPosition.Offset + 1, nextIncarnation);
                        await RunHostToCompletionAsync(initialPosition.Offset, sourceIncarnation);
                        if (await system.QueryOffset(StorageTransferPreflight.ConsumerReference, next) != 0)
                            throw new InvalidOperationException("A wrong ceiling or incarnation advanced RabbitMQ.");
                        try { await SwitchAsync(); throw new InvalidOperationException("Behind consumer was accepted."); }
                        catch (InvalidOperationException error) when (error.Message.Contains("consumer watermark", StringComparison.Ordinal)) { }
                        await RequirePausedAsync();

                        var disconnected = false;
                        try
                        {
                            await materializer.MaterializeBatchAsync(next, newOwner.OriginalConfig, initialPosition.Offset,
                                async broker =>
                                {
                                    await broker.Close();
                                    disconnected = broker.IsClosed;
                                    throw new IOException("Controlled consumer disconnect after SQL commit.");
                                }, default);
                            throw new InvalidOperationException("The consumer did not disconnect.");
                        }
                        catch (IOException) when (disconnected) { }

                        var firstEffect = await RequireCommittedEffectAsync();
                        if (await system.QueryOffset(StorageTransferPreflight.ConsumerReference, next) != 0)
                            throw new InvalidOperationException("RabbitMQ advanced despite the post-commit disconnect.");
                        try { await SwitchAsync(); throw new InvalidOperationException("Cutover accepted a lagging broker checkpoint."); }
                        catch (InvalidOperationException error) when (error.Message.Contains("consumer watermark", StringComparison.Ordinal)) { }
                        await RequirePausedAsync();

                        await RunHostToCompletionAsync(initialPosition.Offset, nextIncarnation);
                        if (await system.QueryOffset(StorageTransferPreflight.ConsumerReference, next) != (ulong)initialPosition.Offset
                            || await RequireCommittedEffectAsync() != firstEffect)
                            throw new InvalidOperationException("Replay did not restore tracking with the original SQL effect.");
                        Console.WriteLine("TX14_RESTARTED_HOST_REPLAYED_ONE_EFFECT_AND_STOPPED_AT_CONFIRMED_OFFSET");

                        if (dirtyTail)
                        {
                            // Simulate an out-of-band write by the privileged import operator.
                            await PublishFixtureAsync(Encoding.UTF8.GetBytes(eventBeforeTransfer.Envelope));
                            try { await SwitchAsync(); throw new InvalidOperationException("Cutover accepted a post-barrier append."); }
                            catch (InvalidDataException error) when (error.Message.Contains("after the verified closing barrier", StringComparison.Ordinal)) { }
                            await RequirePausedAsync();
                            if (await RequireCommittedEffectAsync() != firstEffect
                                || await system.QueryOffset(StorageTransferPreflight.ConsumerReference, next) != (ulong)initialPosition.Offset)
                                throw new InvalidOperationException("The refused cutover changed checkpoints or durable effects.");
                            Console.WriteLine("TX14_POST_BARRIER_APPEND_REJECTED_ADMISSION_REMAINED_PAUSED");
                            return;
                        }
                        try
                        {
                            await preflight.ResumeDestinationPublishingAsync(customer, next, newOwner.OriginalConfig, default);
                            throw new InvalidOperationException("The publisher grant succeeded before SQL cutover.");
                        }
                        catch (InvalidOperationException error) when (error.Message.Contains("No committed TX14 grant", StringComparison.Ordinal)) { }
                        await RequireGrantStateAsync(null, "(?!)");
                        if (physicalBudget)
                        {
                            var observed = await new StreamEventPositionReader(system).ReadPhysicalSlotsAsync(next, default);
                            var imported = initialPosition.Offset + 2;
                            if (observed <= imported)
                                throw new InvalidOperationException("The budget observation omitted trailing tracking positions.");
                            Console.WriteLine(FormattableString.Invariant(
                                $"TX14_PHYSICAL_BASELINE imported_slots={imported} observed_slots={observed}"));
                            await SetAvailableSlotsAsync(7, ready: null);
                            try { await SwitchAsync(); throw new InvalidOperationException("Cutover took reserved replay headroom."); }
                            catch (SqlException error) when (error.Number == 51064) { }
                            await RequirePausedAsync();
                            await RequireGrantStateAsync(null, "(?!)");
                            await SetAvailableSlotsAsync(8, ready: null);
                        }

                        using (var before = new GrantConnectionCut(forwardBeforeReset: false))
                        using (var client = newOwner.CreateManagementClient(before))
                        {
                            var interrupted = new StorageTransferPreflight(connection, new RabbitMqPublisherHandoff(client));
                            await RequireResetAsync(() => interrupted.VerifyAndSwitchAsync(customer, source, 1, initialPosition.Offset,
                                oldOwner.ReplacementConfig, next, newOwner.OriginalConfig, default));
                            if (before.Attempts != 1)
                                throw new InvalidOperationException("The pre-apply reset did not intercept exactly one grant.");
                        }
                        await RequireGrantStateAsync(false, "(?!)");
                        await RequirePausedAsync();
                        try
                        {
                            await rotation.SwitchAsync(customer, next, source, oldOwner.ReplacementConfig, default);
                            throw new InvalidOperationException("Ordinary rotation bypassed a pending publisher grant.");
                        }
                        catch (SqlException error) when (error.Number == 51066) { }
                        Console.WriteLine("TX14_GRANT_REQUEST_RESET_BEFORE_APPLY_COMMITTED_DESTINATION_STAYED_READ_ONLY");

                        var scopedPermission = RabbitMqPublisherHandoff.StreamPattern(next);
                        using (var after = new GrantConnectionCut(forwardBeforeReset: true))
                        using (var client = newOwner.CreateManagementClient(after))
                        {
                            var interrupted = new StorageTransferPreflight(connection, new RabbitMqPublisherHandoff(client));
                            await RequireResetAsync(() => interrupted.ResumeDestinationPublishingAsync(customer, next, newOwner.OriginalConfig, default));
                            if (after.Attempts != 1)
                                throw new InvalidOperationException("The post-apply reset did not intercept exactly one grant.");
                        }
                        await RequireGrantStateAsync(false, scopedPermission);
                        await RequirePausedAsync();
                        using (var replay = new GrantConnectionCut(forwardBeforeReset: false))
                        using (var client = newOwner.CreateManagementClient(replay))
                        {
                            var restarted = new StorageTransferPreflight(connection, new RabbitMqPublisherHandoff(client));
                            await restarted.ResumeDestinationPublishingAsync(customer, next, newOwner.OriginalConfig, default);
                            await restarted.ResumeDestinationPublishingAsync(customer, next, newOwner.OriginalConfig, default);
                            if (replay.Attempts != 0)
                                throw new InvalidOperationException("Replay attempted to reapply an already confirmed grant.");
                        }
                        await RequireGrantStateAsync(true, scopedPermission);
                        if (legacyHistory)
                        {
                            await new StreamRouteRotation(connection).PauseAsync(customer, next, default);
                            await RequirePausedAsync();
                            await VerifyLegacyReconstructionAsync();
                            await RequirePausedAsync();
                            return;
                        }

                        var publisher = await StreamSystem.Create(newOwner.OriginalConfig);
                        try
                        {
                            var probe = await publisher.CreateRawProducer(new RawProducerConfig(next) { Reference = next });
                            await probe.Close();
                        }
                        finally { await publisher.Close(); }
                        if (byteScenario == "--tx14-byte-operational")
                        {
                            await Tx14OperationalByteTest.RunAsync(connection, db, system, next, nextIncarnation,
                                newOwner.OriginalConfig, endpoint, timeout, AdmitAsync);
                            return;
                        }
                        if (byteScenario is not null)
                        {
                            await Tx14ByteCapacityTest.RunAsync(connection, db, system, next, nextIncarnation,
                                newOwner.OriginalConfig, endpoint, timeout, customer, byteScenario, AdmitAsync);
                            return;
                        }
                        if (physicalBudget)
                        {
                            await SetAvailableSlotsAsync(8, ready: false);
                            await RequirePausedAsync();
                            await new SqlStreamRelayBudget(connection).ReconcileDestinationAsync(next, newOwner.OriginalConfig, default);
                        }
                        var fresh = await AdmitAsync("new");
                        if (fresh.SubmissionId is null || fresh.IsReplay)
                            throw new InvalidOperationException("Verified destination did not reopen admission.");
                        Console.WriteLine("TX14_POST_APPLY_RESET_RECONCILED_WITHOUT_REGRANT_AND_ADMISSION_RESUMED");
                        if (physicalBudget)
                        {
                            var rejected = await AdmitAsync("physical-capacity-rejected", allowUnavailable: true);
                            if (rejected.ErrorCode != "publication_route_unavailable" || rejected.SubmissionId is not null)
                                throw new InvalidOperationException("A fresh request consumed the reserved replay allowance.");
                        }
                        var firstPublication = await Tx14FirstPublicationTest.RunAsync(connection, db, system, endpoint, next, nextIncarnation,
                            newOwner.OriginalConfig, initialPosition.Offset + 1, physicalBudget ? null : PublishFixtureAsync, timeout);
                        if (physicalBudget)
                        {
                            try
                            {
                                await materializer.ContinueBatchAsync(new StorageContinuationScope(next, nextIncarnation, 1, firstPublication.Offset),
                                    newOwner.OriginalConfig, default);
                                throw new InvalidOperationException("Tracking consumed capacity reserved for recovery.");
                            }
                            catch (StreamRelayCapacityException) { }
                            await RequireCommittedEffectAsync();
                            if (await system.QueryOffset(StorageTransferPreflight.ConsumerReference, next) != (ulong)initialPosition.Offset
                                || (await AdmitAsync("physical-after-replay", allowUnavailable: true)).ErrorCode != "publication_route_unavailable")
                                throw new InvalidOperationException("Exhausted capacity did not keep tracking and admission stopped.");
                            var physical = await new StreamEventPositionReader(system).ReadPhysicalSlotsAsync(next, default);
                            await using var verify = new SqlCommand("""
                                SELECT Capacity, Reserved, PhysicalBudgetReady FROM integration.StreamRelayBudgets
                                WHERE Incarnation = @incarnation;
                                """, db);
                            verify.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = nextIncarnation;
                            await using var row = await verify.ExecuteReaderAsync();
                            if (!await row.ReadAsync() || row.GetInt32(0) != row.GetInt32(1)
                                || !row.GetBoolean(2) || physical > row.GetInt32(0))
                                throw new InvalidOperationException("The budget did not stop safely within its physical offset limit.");
                            Console.WriteLine(FormattableString.Invariant(
                                $"TX14_PHYSICAL_BUDGET_STOPPED physical_slots={physical} reserved={row.GetInt32(1)} capacity={row.GetInt32(0)} replay_slots=4"));
                            return;
                        }
                        var continuation = await CheckContinuationAsync(firstPublication);
                        if (secondTransfer)
                        {
                            await RunHostToCompletionAsync(continuation.Later.Offset, nextIncarnation, continueAfterCutover: true);
                            await Tx14SecondTransferTest.RunAsync(connection, db, system, config, endpoint, timeout, customer,
                                next, newOwner, continuation.Later.Offset, fresh.SubmissionId.Value,
                                [(oldEvent, initialPosition.Offset), firstPublication, continuation.Second, continuation.Later]);
                        }

                        async Task SetAvailableSlotsAsync(int free, bool? ready)
                        {
                            await using var shrink = new SqlCommand("""
                                UPDATE integration.StreamRelayBudgets SET Capacity = Reserved + @free,
                                    PhysicalBudgetReady = COALESCE(@ready, PhysicalBudgetReady)
                                WHERE Incarnation = @incarnation;
                                """, db);
                            shrink.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = nextIncarnation;
                            shrink.Parameters.Add("@free", SqlDbType.Int).Value = free;
                            shrink.Parameters.Add("@ready", SqlDbType.Bit).Value = (object?)ready ?? DBNull.Value;
                            await shrink.ExecuteNonQueryAsync();
                        }

                        async Task<((Guid Id, long Offset) Second, (Guid Id, long Offset) Later)> CheckContinuationAsync(
                            (Guid EventId, long Offset) first)
                        {
                            var scope = new StorageContinuationScope(next, nextIncarnation, 1, first.Offset);
                            try
                            {
                                await materializer.ContinueBatchAsync(scope with { ConfirmedOffset = first.Offset - 1 },
                                    newOwner.OriginalConfig, default);
                                throw new InvalidOperationException("A tracking position was accepted as an SQL publication ceiling.");
                            }
                            catch (InvalidOperationException error) when (error.Message.Contains("ceiling has no confirmed publication", StringComparison.Ordinal)) { }

                            // A tracking gap is safe only when SQL expects no user event inside it.
                            await using (var drift = new SqlCommand("""
                                UPDATE integration.PublicationConfirmations SET StreamOffset = @offset WHERE EventId = @event;
                                """, db))
                            {
                                drift.Parameters.Add("@event", SqlDbType.UniqueIdentifier).Value = first.EventId;
                                drift.Parameters.Add("@offset", SqlDbType.BigInt).Value = first.Offset - 1;
                                await drift.ExecuteNonQueryAsync();
                                try
                                {
                                    await materializer.ContinueBatchAsync(scope with { ConfirmedOffset = first.Offset - 1 },
                                        newOwner.OriginalConfig, default);
                                    throw new InvalidOperationException("The consumer skipped a position claimed by SQL.");
                                }
                                catch (InvalidDataException error) when (error.Message.Contains("confirmed event was skipped", StringComparison.Ordinal)) { }
                                finally
                                {
                                    drift.Parameters["@offset"].Value = first.Offset;
                                    await drift.ExecuteNonQueryAsync();
                                }
                            }
                            if (await system.QueryOffset(StorageTransferPreflight.ConsumerReference, next) != (ulong)initialPosition.Offset
                                || await ReadEffectAsync(first.EventId, first.Offset - 1) is not null)
                                throw new InvalidOperationException("A conflicting SQL position advanced materialization.");

                            var cut = false;
                            try
                            {
                                await materializer.ContinueBatchAsync(scope, newOwner.OriginalConfig, async broker =>
                                {
                                    await broker.Close();
                                    cut = broker.IsClosed;
                                    throw new IOException("Controlled post-cutover disconnect after SQL commit.");
                                }, default);
                                throw new InvalidOperationException("The consumer did not disconnect after commit.");
                            }
                            catch (IOException) when (cut) { }
                            var originalEffect = await ReadEffectAsync(first.EventId, first.Offset);
                            if (originalEffect is null
                                || await system.QueryOffset(StorageTransferPreflight.ConsumerReference, next) != (ulong)initialPosition.Offset)
                                throw new InvalidOperationException("The split SQL/RabbitMQ checkpoint was not observed.");

                            await RunHostToCompletionAsync(first.Offset, nextIncarnation, continueAfterCutover: true);
                            if (await system.QueryOffset(StorageTransferPreflight.ConsumerReference, next) != (ulong)first.Offset
                                || await ReadEffectAsync(first.EventId, first.Offset) != originalEffect)
                                throw new InvalidOperationException("Hosted recovery did not retain the original effect and advance tracking.");

                            var pump = new OutboxPump(newPending, new PublishOutboxEvent(store, newJournal));
                            var secondEvent = await PublishNextAsync("post-cutover-2");
                            var laterEvent = await PublishNextAsync("post-cutover-3");
                            await RunHostToCompletionAsync(secondEvent.Offset, nextIncarnation, continueAfterCutover: true);
                            if (await system.QueryOffset(StorageTransferPreflight.ConsumerReference, next) != (ulong)secondEvent.Offset
                                || await ReadEffectAsync(secondEvent.Id, secondEvent.Offset) is null
                                || await ReadEffectAsync(laterEvent.Id, secondEvent.Offset) is not null)
                                throw new InvalidOperationException("The continuation did not stop at its confirmed ceiling.");

                            Console.WriteLine(FormattableString.Invariant(
                                $"TX14_CONTINUATION_RECOVERED_ONCE first_offset={first.Offset} new_ceiling={secondEvent.Offset} later_pending={laterEvent.Offset}"));
                            return (secondEvent, laterEvent);

                            async Task<(Guid Id, long Offset)> PublishNextAsync(string key)
                            {
                                var admitted = await AdmitAsync(key);
                                if (admitted.SubmissionId is null || admitted.IsReplay)
                                    throw new InvalidOperationException("The continuation fixture could not admit a fresh event.");
                                var id = (await newPending.ReadPendingIdsAsync(2, default)).Single();
                                if (await pump.RunOnceAsync(1, default) != 1)
                                    throw new InvalidOperationException("The continuation fixture did not publish its event.");
                                await using var find = new SqlCommand("""
                                    SELECT StreamOffset FROM integration.PublicationConfirmations WHERE EventId = @event;
                                    """, db);
                                find.Parameters.Add("@event", SqlDbType.UniqueIdentifier).Value = id;
                                return (id, (long)(await find.ExecuteScalarAsync())!);
                            }

                            async Task<DateTime?> ReadEffectAsync(Guid id, long at)
                            {
                                await using var check = new SqlCommand("""
                                    SELECT m.MaterializedAt FROM integration.MaterializedAdmissions m
                                    JOIN integration.StorageConsumerCheckpoints c ON c.Incarnation = @incarnation
                                    WHERE m.EventId = @event AND c.CommittedOffset = @offset AND c.EffectsCommitted = 1;
                                    """, db);
                                check.Parameters.Add("@event", SqlDbType.UniqueIdentifier).Value = id;
                                check.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = nextIncarnation;
                                check.Parameters.Add("@offset", SqlDbType.BigInt).Value = at;
                                return await check.ExecuteScalarAsync() as DateTime?;
                            }
                        }

                        async Task RequireGrantStateAsync(bool? completed, string expectedWrite)
                        {
                            await using var check = new SqlCommand("""
                                SELECT CONVERT(bit, CASE WHEN PublishingEnabledAt IS NOT NULL THEN 1 ELSE 0 END)
                                FROM integration.StorageCutoverPublisherGrants WHERE DestinationIncarnation = @incarnation;
                                """, db);
                            check.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = nextIncarnation;
                            if (await check.ExecuteScalarAsync() as bool? != completed
                                || await newOwner.ReadOriginalWritePermissionAsync() != expectedWrite)
                                throw new InvalidOperationException("SQL and RabbitMQ do not reflect the expected grant state.");
                        }

                        async Task VerifyLegacyReconstructionAsync()
                        {
                            // Only the fresh synthetic destination is rewritten here, to model a pre-manifest cutover.
                            await using (var clear = new SqlCommand("""
                                DELETE integration.StorageTransferPublications WHERE DestinationIncarnation = @incarnation;
                                """, db))
                            {
                                clear.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = nextIncarnation;
                                if (await clear.ExecuteNonQueryAsync() != 1)
                                    throw new InvalidOperationException("The legacy fixture did not start with one imported event.");
                            }
                            await system.DeleteStream(next);
                            await system.CreateStream(new StreamSpec(next));
                            await WriteMarkerAsync(system, next, nextIncarnation, timeout);
                            await PublishFixtureAsync(Encoding.UTF8.GetBytes(eventBeforeTransfer.Envelope));

                            Task<int> ReconstructAsync(CancellationToken token = default) =>
                                new StorageTransferPreflight(connection, oldOwner.BrokerHandoff)
                                    .ReconstructImportedHistoryAsync(customer, source, 1, oldOwner.ReplacementConfig,
                                        next, newOwner.OriginalConfig, token);

                            using (var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(4)))
                            {
                                try
                                {
                                    await ReconstructAsync(deadline.Token);
                                    throw new InvalidOperationException("A legacy history without its closing barrier was accepted.");
                                }
                                catch (OperationCanceledException) when (deadline.IsCancellationRequested) { }
                            }
                            await using (var empty = new SqlCommand("""
                                SELECT
                                    (SELECT COUNT(*) FROM integration.StorageTransferPublications WHERE DestinationIncarnation = @incarnation)
                                  + (SELECT COUNT(*) FROM integration.StorageTransferHistoryRepairs WHERE DestinationIncarnation = @incarnation);
                                """, db))
                            {
                                empty.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = nextIncarnation;
                                if ((int)(await empty.ExecuteScalarAsync())! != 0)
                                    throw new InvalidOperationException("Rejecting an incomplete legacy history wrote durable rows.");
                            }
                            await RequirePausedAsync();

                            await PublishFixtureAsync(StreamEventPositionReader.EncodeLookupBarrier(Guid.NewGuid()));
                            if (await ReconstructAsync() != 1)
                                throw new InvalidOperationException("The verified legacy history was not reconstructed.");
                            var recordedAt = await ReadRepairAsync();
                            if (await ReconstructAsync() != 0 || await ReadRepairAsync() != recordedAt
                                || await RequireCommittedEffectAsync() != firstEffect)
                                throw new InvalidOperationException("Reconstruction replay changed a stored effect or the repair audit.");
                            Console.WriteLine("TX14_LEGACY_INCOMPLETE_REJECTED_COMPLETE_HISTORY_RECONSTRUCTED_ONCE");

                            async Task<DateTime> ReadRepairAsync()
                            {
                                await using var find = new SqlCommand("""
                                    SELECT r.ReconstructedAt FROM integration.StorageTransferHistoryRepairs r
                                    JOIN integration.StorageTransferPublications h ON h.DestinationIncarnation = r.DestinationIncarnation
                                    WHERE r.DestinationIncarnation = @incarnation AND r.OriginalSourceIncarnation = @source
                                        AND h.EventId = @event AND h.StreamOffset = @offset;
                                    """, db);
                                find.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = nextIncarnation;
                                find.Parameters.Add("@source", SqlDbType.UniqueIdentifier).Value = sourceIncarnation;
                                find.Parameters.Add("@event", SqlDbType.UniqueIdentifier).Value = oldEvent;
                                find.Parameters.Add("@offset", SqlDbType.BigInt).Value = initialPosition.Offset;
                                return await find.ExecuteScalarAsync() is DateTime time
                                    ? time : throw new InvalidOperationException("The repair was not recorded with its verified origin and offset.");
                            }
                        }

                        static async Task RequireResetAsync(Func<Task> action)
                        {
                            try { await action(); }
                            catch (HttpRequestException error) when (error.InnerException is IOException or System.Net.Sockets.SocketException)
                            {
                                return;
                            }
                            throw new InvalidOperationException("The management grant did not observe a transport reset.");
                        }

                        IHost CreateHost(long ceiling, Guid incarnation, bool continueAfterCutover = false)
                        {
                            var broker = newOwner.OriginalConfig;
                            var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { DisableDefaults = true });
                            builder.Logging.AddSimpleConsole();
                            builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
                            {
                                ["ConnectionStrings:SmsGateway"] = connection,
                                ["Tx14:Enabled"] = "true",
                                ["Tx14:ContinueAfterCutover"] = continueAfterCutover ? "true" : "false",
                                ["Tx14:SourceProducer"] = source,
                                ["Tx14:SourcePreviousGeneration"] = "1",
                                ["Tx14:DestinationProducer"] = next,
                                ["Tx14:DestinationGeneration"] = "1",
                                ["Tx14:DestinationIncarnation"] = incarnation.ToString(),
                                ["Tx14:ConfirmedOffset"] = ceiling.ToString(System.Globalization.CultureInfo.InvariantCulture),
                                ["Tx14:Host"] = endpoint.Address.ToString(),
                                ["Tx14:Port"] = endpoint.Port.ToString(System.Globalization.CultureInfo.InvariantCulture),
                                ["Tx14:VirtualHost"] = broker.VirtualHost,
                                ["Tx14:User"] = broker.UserName,
                                ["Tx14:Password"] = broker.Password
                            });
                            builder.Services.AddTx14Materializer(builder.Configuration);
                            return builder.Build();
                        }

                        async Task RunHostToCompletionAsync(long ceiling, Guid incarnation, bool continueAfterCutover = false)
                        {
                            using var host = CreateHost(ceiling, incarnation, continueAfterCutover);
                            using var limit = new CancellationTokenSource(timeout);
                            await host.StartAsync(limit.Token);
                            var worker = host.Services.GetServices<IHostedService>().OfType<BackgroundService>().Single();
                            await worker.ExecuteTask!.WaitAsync(limit.Token);
                            await host.StopAsync(limit.Token);
                        }

                        async Task<DateTime> RequireCommittedEffectAsync()
                        {
                            await using var check = new SqlCommand("""
                                SELECT MaterializedAt FROM integration.MaterializedAdmissions WHERE EventId = @event
                                    AND EXISTS (SELECT 1 FROM integration.StorageConsumerCheckpoints
                                        WHERE Incarnation = @incarnation AND CommittedOffset = @offset AND EffectsCommitted = 1);
                                """, db);
                            check.Parameters.Add("@event", SqlDbType.UniqueIdentifier).Value = oldEvent;
                            check.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = nextIncarnation;
                            check.Parameters.Add("@offset", SqlDbType.BigInt).Value = initialPosition.Offset;
                            return await check.ExecuteScalarAsync() is DateTime time
                                ? time : throw new InvalidOperationException("No durable SQL effect and matching checkpoint.");
                        }

                        async Task PublishFixtureAsync(byte[] payload)
                        {
                            var receipt = new TaskCompletionSource<Confirmation>(TaskCreationOptions.RunContinuationsAsynchronously);
                            var writer = await system.CreateRawProducer(new RawProducerConfig(next)
                            {
                                ConfirmHandler = result => receipt.TrySetResult(result)
                            });
                            try
                            {
                                await writer.Send(1, new Message(payload));
                                if ((await receipt.Task.WaitAsync(timeout)).Code != ResponseCode.Ok)
                                    throw new InvalidOperationException("Destination fixture publication was not confirmed.");
                            }
                            finally { await writer.Close(); }
                        }
                    }
                }
                await rotation.SwitchAsync(customer, source, next, newOwner.OriginalConfig, default);
                try
                {
                    await rotation.SwitchAsync(customer, source, next, newOwner.OriginalConfig, default);
                    throw new InvalidOperationException("The rotation accepted a stale source route.");
                }
                catch (SqlException error) when (error.Number == 51060) { }

                var oldReplay = await AdmitAsync("old");
                var fresh = await AdmitAsync("new");
                if (!oldReplay.IsReplay || oldReplay.SubmissionId != old.SubmissionId || fresh.IsReplay)
                    throw new InvalidOperationException("Rotation did not preserve the old admission identity.");
                var freshEvent = (await newPending.ReadPendingIdsAsync(10, default)).Single();
                if (freshEvent == oldEvent || (await oldPending.ReadPendingIdsAsync(10, default)).Count != 0)
                    throw new InvalidOperationException("A committed event was assigned again during rotation.");
                var newPump = new OutboxPump(newPending, new PublishOutboxEvent(store, newJournal));
                if (await newPump.RunOnceAsync(1, default) != 1)
                    throw new InvalidOperationException("The destination did not publish its new event.");
                await RequirePositionAsync(db, freshEvent, new JournalPosition(nextIncarnation, next, 1));
                await RequirePositionAsync(db, oldEvent, initialPosition);
                Console.WriteLine("PAUSED_NEW_ADMISSION_BLOCKED_REPLAY_SUCCEEDED_AND_VERIFIED_CUTOVER_RESUMED");

                async Task RequirePausedAsync()
                {
                    var result = await AdmitAsync("new", allowUnavailable: true);
                    if (result.ErrorCode != "publication_route_unavailable" || result.SubmissionId is not null)
                        throw new InvalidOperationException("Fresh admission was not blocked while the route was paused.");
                }

                async Task<AdmissionResult> AdmitAsync(string key, bool allowUnavailable = false, string? parts = null)
                {
                    var result = await admission.AdmitAsync(customer, "rotation-fixture", key,
                        SHA256.HashData(Encoding.UTF8.GetBytes(key)), "+12025550123",
                        parts ?? """[{"Encoding":0,"Payload":"41"}]""", "IRR", 10, 1, default);
                    if (result.ErrorCode is not null && !allowUnavailable)
                        throw new InvalidOperationException($"Unexpected admission result: {result.ErrorCode}.");
                    return result;
                }
            }
            finally
            {
                try { await system.DeleteStream(next); }
                finally { await system.DeleteStream(source); }
            }
        }
        finally
        {
            await system.Close();
            await using var cleanup = new SqlCommand(
                "DELETE integration.AdmissionPublisherRoutes WHERE CustomerId = @customer;", db);
            cleanup.Parameters.Add("@customer", SqlDbType.BigInt).Value = customer;
            await cleanup.ExecuteNonQueryAsync();
        }
    }

    private static async Task RejectPreflightAsync(Func<Task<StorageTransferEvidence>> check, int? number = null)
    {
        try { await check(); }
        catch (SqlException error) when (error.Number == number) { return; }
        catch (InvalidOperationException error) when (number is null &&
            (error.Message == "A completed fenced handoff is required."
              || error.Message == "The requested watermark differs from the SQL publication watermark.")) { return; }
        throw new InvalidOperationException("TX14 preflight did not reject the unsafe state.");
    }

    internal static async Task ProvisionSqlAsync(SqlConnection db, BrokerFenceFixture fixture,
        SqlStreamPublisherAuthorityStore authorities, string producer, Guid incarnation, int capacity, int replayAllowance = 1)
    {
        await using var command = new SqlCommand("INSERT integration.StreamProducers VALUES (@producer, @producer, 1);", db);
        command.Parameters.Add("@producer", SqlDbType.NVarChar, 128).Value = producer;
        await command.ExecuteNonQueryAsync();
        await fixture.RegisterAuthorityAsync(db, producer);
        await authorities.RegisterIncarnationAsync(producer, incarnation, default);
        command.CommandText = """
            INSERT integration.StreamRelayBudgets (Incarnation, Capacity, ReplayAllowance)
            VALUES (@incarnation, @capacity, @allowance);
            """;
        command.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = incarnation;
        command.Parameters.Add("@capacity", SqlDbType.Int).Value = capacity;
        command.Parameters.Add("@allowance", SqlDbType.Int).Value = replayAllowance;
        await command.ExecuteNonQueryAsync();
    }

    private static async Task WriteMarkerAsync(StreamSystem system, string stream, Guid incarnation, TimeSpan timeout)
    {
        var received = new TaskCompletionSource<Confirmation>(TaskCreationOptions.RunContinuationsAsynchronously);
        var producer = await system.CreateRawProducer(new RawProducerConfig(stream)
        {
            ConfirmHandler = result => received.TrySetResult(result)
        });
        try
        {
            await producer.Send(1, new Message(StreamEventPositionReader.EncodeIncarnationMarker(incarnation)));
            if ((await received.Task.WaitAsync(timeout)).Code != ResponseCode.Ok)
                throw new InvalidOperationException("The test stream marker was not confirmed.");
        }
        finally { await producer.Close(); }
    }

    private static async Task RequirePositionAsync(SqlConnection db, Guid eventId, JournalPosition position)
    {
        await using var command = new SqlCommand("""
            SELECT c.StreamIncarnation, c.StreamPartition, c.StreamOffset
            FROM integration.PublicationConfirmations c
            JOIN integration.OutboxEvents o ON o.EventId = c.EventId AND o.PublishedAt = c.ConfirmedAt
            WHERE c.EventId = @event;
            """, db);
        command.Parameters.Add("@event", SqlDbType.UniqueIdentifier).Value = eventId;
        await using var row = await command.ExecuteReaderAsync();
        if (!await row.ReadAsync() || new JournalPosition(row.GetGuid(0), row.GetString(1), row.GetInt64(2)) != position)
            throw new InvalidOperationException("The durable publication evidence did not match the journal.");
    }
}
