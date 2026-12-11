using System.Data;
using System.Net;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using RabbitMQ.Stream.Client;
using SmsGateway.Application;
using SmsGateway.Infrastructure;

internal static class Tx14ByteCapacityTest
{
    private const int SegmentBytes = 4096;
    private const int TestLimitBytes = 16 * 1024;
    private const int AttemptBytes = 4096;
    private const long MinimumRealDiskFree = 2L * 1024 * 1024 * 1024;

    public static StreamSpec CreateSpec(string stream, string scenario) => new(stream)
    {
        MaxSegmentSizeBytes = SegmentBytes,
        MaxLengthBytes = (ulong)RetentionBytes(scenario)
    };

    public static async Task RunAsync(string connection, SqlConnection db, StreamSystem observation, string stream,
        Guid incarnation, StreamSystemConfig owner, IPEndPoint endpoint, TimeSpan timeout, long customer,
        string scenario, Func<string, bool, string?, Task<AdmissionResult>> admit)
    {
        var root = Environment.GetEnvironmentVariable("TX14_RABBIT_STREAM_DATA")
            ?? throw new InvalidOperationException("Set TX14_RABBIT_STREAM_DATA to the local development node's Stream directory.");
        if (!Path.IsPathFullyQualified(root))
            throw new InvalidOperationException("The broker data directory must be absolute.");
        var directory = Directory.EnumerateDirectories(root, $"*{stream}*", SearchOption.AllDirectories).Single();
        var drive = new DriveInfo(Path.GetPathRoot(directory)!);
        var retention = RetentionBytes(scenario);
        var diskQuota = scenario == "--tx14-byte-disk" ? TestLimitBytes : retention * 2;
        var parts = JsonSerializer.Serialize(Enumerable.Repeat(new { Encoding = 0, Payload = new string('A', 280) }, 8));
        var ids = new SqlPublishingIdStore(connection);
        var authorities = new SqlStreamPublisherAuthorityStore(connection);
        var budget = new SqlStreamRelayBudget(connection);
        var store = new SqlPublicationStore(connection);
        var pending = new SqlPendingOutbox(connection, stream);
        var journal = new RabbitConfirmedJournal(stream, owner, ids, authorities, budget);
        var pump = new OutboxPump(pending, new PublishOutboxEvent(store, journal));
        var consumer = new StorageJournalMaterializer(connection);
        var footprint = StreamSegmentMeasurement.Read(directory);
        var initial = footprint;
        var warmed = 0;
        while (Remaining(footprint) >= 3 * AttemptBytes)
        {
            if (++warmed > 12)
                throw new InvalidOperationException("The byte pressure fixture did not approach its configured threshold.");
            var id = await AdmitOneAsync($"byte-warm-{warmed}");
            if (await pump.RunOnceAsync(1, default) != 1)
                throw new InvalidOperationException("The byte fixture could not publish the warm-up event.");
            var position = await ReadConfirmedOffsetAsync(id);
            await consumer.ContinueBatchAsync(new StorageContinuationScope(stream, incarnation, 1, position), owner, default);
            var after = StreamSegmentMeasurement.Read(directory);
            if (after.TotalBytes - footprint.TotalBytes > AttemptBytes)
                throw new InvalidOperationException("The measured warm-up exceeded the fixture's conservative byte allowance.");
            footprint = after;
        }

        if (Remaining(footprint) < 2 * AttemptBytes)
            throw new InvalidOperationException("The fixture failed to preserve one publication and one replay.");
        const string pendingKey = "byte-last";
        var last = await AdmitOneAsync(pendingKey);
        var publication = await store.ReadPendingAsync(last, default)
            ?? throw new InvalidOperationException("The last byte-test event is not pending.");

        // The extra request would take one attempt in addition to the pending event and its replay.
        var retentionRemaining = retention - footprint.TotalBytes;
        var diskRemaining = DiskRemaining(footprint);
        var reason = retentionRemaining < diskRemaining ? "retention" : "disk";
        if (reason != (scenario == "--tx14-byte-disk" ? "disk" : "retention"))
            throw new InvalidOperationException("The fixture was limited by the wrong threshold.");
        await new StreamRouteRotation(connection).PauseAsync(customer, stream, default);
        var rejected = await admit("byte-rejected", true, parts);
        if (rejected.ErrorCode != "publication_route_unavailable" || rejected.SubmissionId is not null
            || !(await pending.ReadPendingIdsAsync(2, default)).SequenceEqual([last]))
            throw new InvalidOperationException("Admission did not preserve the pending drain and replay allowance.");

        await using (var proxy = new ConfirmationCutRelay(endpoint))
        {
            var faulted = new RabbitConfirmedJournal(stream, owner with
            {
                Endpoints = [proxy.Endpoint],
                AddressResolver = new AddressResolver(proxy.Endpoint)
            }, ids, authorities, budget);
            try
            {
                await new PublishOutboxEvent(store, faulted).ExecuteAsync(last, default);
                throw new InvalidOperationException("The byte fixture did not lose its publication confirm.");
            }
            catch (Exception error) when (error is IOException or TimeoutException && proxy.Cut.IsCompletedSuccessfully) { }
        }

        var afterCut = StreamSegmentMeasurement.Read(directory);
        if (await store.ReadPendingAsync(last, default) is null || Remaining(afterCut) < AttemptBytes
            || afterCut.TotalBytes - footprint.TotalBytes > AttemptBytes)
            throw new InvalidOperationException("The real first append did not leave the planned byte budget for replay.");
        var original = await StreamReplayCheck.ReadOffsetAsync(observation, stream, publication.Envelope, timeout);
        var sequence = await observation.QuerySequence(stream, stream);
        if (await pump.RunOnceAsync(1, default) != 1 || await pump.RunOnceAsync(1, default) != 0
            || await observation.QuerySequence(stream, stream) != sequence || await ReadConfirmedOffsetAsync(last) != (long)original)
            throw new InvalidOperationException("The byte-budget replay duplicated or moved the original publication.");
        var replay = await admit(pendingKey, false, parts);
        if (!replay.IsReplay || replay.SubmissionId is null)
            throw new InvalidOperationException("Admission replay did not remain available during the byte stop.");
        var final = StreamSegmentMeasurement.Read(directory);
        if (final.Segments < 2 || final.TrackingDelta <= initial.TrackingDelta || final.TrackingSnapshot <= 0
            || final.TotalBytes - afterCut.TotalBytes > AttemptBytes || Remaining(final) <= 0
            || (await observation.StreamStats(stream)).FirstOffset() != 0)
            throw new InvalidOperationException("The fixture did not observe segment rollover and a safe replay below the threshold.");

        Console.WriteLine(FormattableString.Invariant(
            $"TX14_BYTE_STOP reason={reason} retention_limit={retention} fixture_disk_quota={diskQuota} volume_free={drive.AvailableFreeSpace} before={footprint.TotalBytes} after_cut={afterCut.TotalBytes} after_replay={final.TotalBytes} replay_growth={final.TotalBytes - afterCut.TotalBytes}"));
        Console.WriteLine(FormattableString.Invariant(
            $"TX14_SEGMENT_BYTES segments={final.Segments} user={final.UserBytes} tracking_trailers={final.TrackingTrailers} tracking_delta={final.TrackingDelta} tracking_snapshot={final.TrackingSnapshot} index={final.IndexBytes} segment_headers={final.SegmentHeaders}"));

        long DiskRemaining(StreamSegmentMeasurement sample) =>
            Math.Min(drive.AvailableFreeSpace - MinimumRealDiskFree, diskQuota - sample.TotalBytes);

        long Remaining(StreamSegmentMeasurement sample) => Math.Min(retention - sample.TotalBytes, DiskRemaining(sample));

        async Task<Guid> AdmitOneAsync(string key)
        {
            var result = await admit(key, false, parts);
            if (result.SubmissionId is null || result.IsReplay)
                throw new InvalidOperationException("The byte-test request was not admitted.");
            return (await pending.ReadPendingIdsAsync(2, default)).Single();
        }

        async Task<long> ReadConfirmedOffsetAsync(Guid id)
        {
            await using var find = new SqlCommand("""
                SELECT c.StreamOffset FROM integration.PublicationConfirmations c
                JOIN integration.OutboxEvents o ON o.EventId = c.EventId AND o.PublishedAt = c.ConfirmedAt
                WHERE c.EventId = @event AND c.StreamIncarnation = @incarnation AND c.StreamPartition = @stream;
                """, db);
            find.Parameters.Add("@event", SqlDbType.UniqueIdentifier).Value = id;
            find.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = incarnation;
            find.Parameters.Add("@stream", SqlDbType.NVarChar, 128).Value = stream;
            return await find.ExecuteScalarAsync() is long offset ? offset
                : throw new InvalidOperationException("The fixture has no matching published SQL event.");
        }
    }

    private static int RetentionBytes(string scenario) => scenario == "--tx14-byte-disk" ? TestLimitBytes * 2 : TestLimitBytes;
}
