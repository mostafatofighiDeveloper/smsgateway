using System.Data;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Data.SqlClient;
using RabbitMQ.Stream.Client;
using SmsGateway.Application;
using SmsGateway.Infrastructure;

internal static class Tx14SecondTransferTest
{
    public static async Task RunAsync(string connection, SqlConnection db, StreamSystem admin, StreamSystemConfig config,
        IPEndPoint endpoint, TimeSpan timeout, long customer, string source, BrokerFenceFixture sourceOwner, long ceiling,
        long firstSubmission, (Guid Id, long Offset)[] expected)
    {
        var destination = "rotate-third-" + Guid.NewGuid().ToString("N");
        var incarnation = Guid.NewGuid();
        await using var target = new BrokerFenceFixture(config, endpoint, Guid.NewGuid(), destination, timeout);
        await StreamRotationTest.ProvisionSqlAsync(db, target, new SqlStreamPublisherAuthorityStore(connection),
            destination, incarnation, capacity: 100);
        await target.ProvisionAsync();
        await target.SealDestinationAsync();
        await admin.CreateStream(new StreamSpec(destination));
        try
        {
            await new StreamRouteRotation(connection).PauseAsync(customer, source, default);
            await RequirePausedAsync();
            var oldSession = await StreamSystem.Create(sourceOwner.OriginalConfig);
            try
            {
                var disconnected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                await oldSession.CreateRawProducer(new RawProducerConfig(source)
                {
                    ConnectionClosedHandler = _ => { disconnected.TrySetResult(); return Task.CompletedTask; }
                });
                await sourceOwner.TransferAsync(disconnected.Task, connection, source, reconcile: false);
            }
            finally { await oldSession.Close(); }

            var preflight = new StorageTransferPreflight(connection, target.BrokerHandoff);
            Task<StorageTransferEvidence> SwitchAsync(StorageTransferPreflight operation) =>
                operation.VerifyAndSwitchAsync(customer, source, 1, ceiling, sourceOwner.ReplacementConfig,
                    destination, target.OriginalConfig, default);
            var evidence = await preflight.CheckAsync(source, 1, ceiling, sourceOwner.ReplacementConfig, default);
            if (evidence.ConfirmedEvents != expected.Length || evidence.PublishingId != expected.Length - 1)
                throw new InvalidOperationException("The second transfer did not distinguish imported events from native publishing IDs.");
            var records = await preflight.PrepareDestinationHistoryAsync(source, 1, ceiling,
                sourceOwner.ReplacementConfig, incarnation, default);
            var originalEffects = new Dictionary<Guid, DateTime>();
            foreach (var item in expected)
            {
                originalEffects.Add(item.Id, await ReadEffectAsync(item.Id));
                var publication = await new SqlPublicationStore(connection).ReadConfirmedAsync(item.Id, default)
                    ?? throw new InvalidOperationException("The source event has no SQL confirmation.");
                if (!records[(int)item.Offset].AsSpan().SequenceEqual(Encoding.UTF8.GetBytes(publication.Envelope)))
                    throw new InvalidOperationException("The copy plan changed a confirmed position or canonical envelope.");
            }

            // A native event in the imported event's slot must fail, even though its bytes are valid.
            await WriteAsync([records[0], records[(int)expected[1].Offset]]);
            try { await SwitchAsync(preflight); throw new InvalidOperationException("The second transfer accepted divergent history."); }
            catch (InvalidDataException) { }
            await RequirePausedAsync();
            await admin.DeleteStream(destination);
            await admin.CreateStream(new StreamSpec(destination));
            await WriteAsync(records);
            var materializer = new StorageJournalMaterializer(connection);
            var scope = new StorageMaterializationScope(source, 1, destination, incarnation, 1, ceiling);
            if (await materializer.MaterializeTransferBatchAsync(scope, target.OriginalConfig, default) != ceiling)
                throw new InvalidOperationException("The destination did not materialize the complete transfer range.");

            await using (var budget = new SqlCommand("""
                UPDATE integration.StreamRelayBudgets SET Reserved = @reserved WHERE Incarnation = @incarnation;
                """, db))
            {
                budget.Parameters.Add("@reserved", SqlDbType.Int).Value = checked((int)ceiling + 2);
                budget.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = incarnation;
                await budget.ExecuteNonQueryAsync();
            }

            using (var cut = new GrantConnectionCut(forwardBeforeReset: true))
            using (var client = target.CreateManagementClient(cut))
            {
                try
                {
                    await SwitchAsync(new StorageTransferPreflight(connection, new RabbitMqPublisherHandoff(client)));
                    throw new InvalidOperationException("The management reset was not observed.");
                }
                catch (HttpRequestException error) when (cut.Attempts == 1
                    && error.InnerException is IOException or System.Net.Sockets.SocketException) { }
            }
            await RequirePausedAsync();
            using (var replay = new GrantConnectionCut(forwardBeforeReset: false))
            using (var client = target.CreateManagementClient(replay))
            {
                var restarted = new StorageTransferPreflight(connection, new RabbitMqPublisherHandoff(client));
                await restarted.ResumeDestinationPublishingAsync(customer, destination, target.OriginalConfig, default);
                if (replay.Attempts != 0)
                    throw new InvalidOperationException("Recovery rewrote the already applied publisher grant.");
            }

            await using (var manifest = new SqlCommand("""
                SELECT EventId, StreamOffset FROM integration.StorageTransferPublications
                WHERE DestinationIncarnation = @incarnation ORDER BY StreamOffset;
                """, db))
            {
                manifest.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = incarnation;
                await using var rows = await manifest.ExecuteReaderAsync();
                foreach (var item in expected)
                    if (!await rows.ReadAsync() || rows.GetGuid(0) != item.Id || rows.GetInt64(1) != item.Offset)
                        throw new InvalidOperationException("The committed second transfer history differs from the original events.");
                if (await rows.ReadAsync())
                    throw new InvalidOperationException("The second transfer history contains an extra event.");
            }
            foreach (var item in expected)
                if (await ReadEffectAsync(item.Id) != originalEffects[item.Id])
                    throw new InvalidOperationException("Materializing the second destination rewrote an existing effect.");
            var replayedAdmission = await AdmitAsync("new");
            var fresh = await AdmitAsync("second-transfer-new");
            var nextOutbox = new SqlPendingOutbox(connection, destination);
            if (!replayedAdmission.IsReplay || replayedAdmission.SubmissionId != firstSubmission
                || fresh.SubmissionId is null || fresh.IsReplay || (await nextOutbox.ReadPendingIdsAsync(2, default)).Count != 1)
                throw new InvalidOperationException("The second transfer failed to reopen admission with stable identity.");
            Console.WriteLine(FormattableString.Invariant(
                $"TX14_SECOND_TRANSFER imported=1 native={evidence.PublishingId} unique={expected.Length} watermark={ceiling} admission_resumed_after_recovery"));

            async Task WriteAsync(IReadOnlyList<byte[]> bodies)
            {
                TaskCompletionSource<Confirmation>? received = null;
                var producer = await admin.CreateRawProducer(new RawProducerConfig(destination)
                {
                    ConfirmHandler = confirmation => received?.TrySetResult(confirmation)
                });
                try
                {
                    for (var index = 0; index < bodies.Count; index++)
                    {
                        received = new(TaskCreationOptions.RunContinuationsAsynchronously);
                        var id = (ulong)index + 1;
                        await producer.Send(id, new Message(bodies[index]));
                        var confirmation = await received.Task.WaitAsync(timeout);
                        if (confirmation.Code != ResponseCode.Ok || confirmation.PublishingId != id)
                            throw new IOException("The fixture import was not confirmed.");
                    }
                }
                finally { await producer.Close(); }
            }
        }
        finally { await admin.DeleteStream(destination); }

        Task<AdmissionResult> AdmitAsync(string key) =>
            new SqlAdmission(connection).AdmitAsync(customer, "rotation-fixture", key, SHA256.HashData(Encoding.UTF8.GetBytes(key)),
                "+12025550123", """[{"Encoding":0,"Payload":"41"}]""", "IRR", 10, 1, default);

        async Task RequirePausedAsync()
        {
            var result = await AdmitAsync("second-transfer-new");
            if (result.ErrorCode != "publication_route_unavailable" || result.SubmissionId is not null)
                throw new InvalidOperationException("Admission reopened before the second transfer was verified.");
        }

        async Task<DateTime> ReadEffectAsync(Guid id)
        {
            await using var read = new SqlCommand(
                "SELECT MaterializedAt FROM integration.MaterializedAdmissions WHERE EventId = @event;", db);
            read.Parameters.Add("@event", SqlDbType.UniqueIdentifier).Value = id;
            return await read.ExecuteScalarAsync() is DateTime time
                ? time : throw new InvalidOperationException("A verified admission has no materialized SQL effect.");
        }
    }
}
