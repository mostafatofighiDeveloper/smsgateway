using System.Data;
using System.Text;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using RabbitMQ.Stream.Client;

namespace SmsGateway.Infrastructure;

public sealed record StorageTransferEvidence(Guid Incarnation, long Generation, long PublishingId, long Offset, int ConfirmedEvents);

/// <summary>Verifies the paused source and its confirmed publication watermark after a fenced publisher handoff.</summary>
public sealed class StorageTransferPreflight(string connectionString, RabbitMqPublisherHandoff handoff)
{
    public const string ConsumerReference = "sms-gateway-materializer";

    /// <summary>Reconstructs a legacy import only from its retained original journals and committed SQL evidence.</summary>
    public async Task<int> ReconstructImportedHistoryAsync(long customerId, string originalSource, long previousGeneration,
        StreamSystemConfig sourceBroker, string destination, StreamSystemConfig destinationBroker, CancellationToken token)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(customerId);
        if (originalSource == destination)
            throw new InvalidOperationException("Reconstruction requires distinct original source and destination Streams.");
        var locks = new SqlPublishingIdStore(connectionString);
        var order = new[] { originalSource, destination }.Order(StringComparer.Ordinal).ToArray();
        await using var first = await locks.AcquireProducerAsync(order[0], token);
        await using var second = await locks.AcquireProducerAsync(order[1], token);
        var authority = await new SqlStreamPublisherAuthorityStore(connectionString).ReadActiveStreamAsync(destination, token)
            ?? throw new InvalidOperationException("The legacy destination has no active Stream authority.");
        if (authority.CutoverBarrierOffset is not long seal || destinationBroker.VirtualHost != authority.VirtualHost
            || destinationBroker.UserName != RabbitMqPublisherHandoff.OwnerUser(authority.ScopeId, authority.Generation))
            throw new InvalidOperationException("The legacy destination has no completed cutover or matching credential.");

        await using var sql = new SqlConnection(connectionString);
        await sql.OpenAsync(token);
        await using var read = new SqlCommand("""
            SELECT g.CommittedAt FROM integration.StorageCutoverPublisherGrants g
            JOIN integration.AdmissionPublisherRoutes r ON r.CustomerId = g.CustomerId AND r.ProducerName = @destination
            WHERE g.DestinationIncarnation = @incarnation AND g.CustomerId = @customer
                AND g.ConfirmedOffset = @watermark AND g.PublishingEnabledAt IS NOT NULL;
            """, sql);
        read.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = authority.Incarnation;
        read.Parameters.Add("@customer", SqlDbType.BigInt).Value = customerId;
        read.Parameters.Add("@destination", SqlDbType.NVarChar, 128).Value = destination;
        read.Parameters.Add("@watermark", SqlDbType.BigInt).Value = seal - 1;
        if (await read.ExecuteScalarAsync(token) is not DateTime committedAt)
            throw new InvalidOperationException("The customer has no matching committed legacy cutover.");

        var verified = await CheckSourceAsync(originalSource, previousGeneration, seal - 1, sourceBroker, token,
            new HistoricalSource(customerId, committedAt));
        var broker = await StreamSystem.Create(destinationBroker);
        try
        {
            await new StreamEventPositionReader(broker).VerifyPublicationPrefixAsync(authority.Stream,
                authority.Incarnation, verified.Publications, token);
        }
        finally { await broker.Close(); }

        await using var tx = (SqlTransaction)await sql.BeginTransactionAsync(IsolationLevel.Serializable, token);
        await using var write = new SqlCommand("""
            IF NOT EXISTS (
                SELECT 1 FROM integration.AdmissionPublisherRoutes r WITH (HOLDLOCK)
                JOIN integration.StreamPublisherAuthorities a WITH (HOLDLOCK) ON a.ProducerName = r.ProducerName
                JOIN integration.StreamIncarnations s WITH (HOLDLOCK) ON s.ProducerName = r.ProducerName
                JOIN integration.StorageCutoverPublisherGrants g WITH (UPDLOCK, HOLDLOCK)
                    ON g.DestinationIncarnation = s.Incarnation AND g.CustomerId = r.CustomerId
                WHERE r.CustomerId = @customer AND r.ProducerName = @destination AND s.Incarnation = @incarnation
                    AND a.Generation = @generation AND a.ScopeId = @scope AND g.CommittedAt = @committedAt
                    AND a.VirtualHost = @vhost AND a.StreamName = @stream
                    AND g.ConfirmedOffset = @watermark AND g.PublishingEnabledAt IS NOT NULL
                    AND NOT EXISTS (SELECT 1 FROM integration.StreamPublisherHandoffs WITH (HOLDLOCK)
                        WHERE ProducerName = r.ProducerName AND CompletedAt IS NULL))
                THROW 51067, 'The legacy cutover changed during reconstruction', 1;

            IF EXISTS (
                SELECT 1 FROM integration.StorageTransferHistoryRepairs WITH (UPDLOCK, HOLDLOCK)
                WHERE DestinationIncarnation = @incarnation AND OriginalSourceIncarnation <> @source)
                THROW 51067, 'The legacy history was reconstructed from a different source', 1;

            DECLARE @verified TABLE (StreamOffset bigint PRIMARY KEY, EventId uniqueidentifier UNIQUE);
            INSERT @verified (StreamOffset, EventId)
                SELECT item.StreamOffset, item.EventId
                FROM OPENJSON(@history) WITH (StreamOffset bigint, EventId uniqueidentifier) item;
            IF EXISTS (SELECT 1 FROM integration.StorageTransferPublications WITH (UPDLOCK, HOLDLOCK)
                WHERE DestinationIncarnation = @incarnation)
            BEGIN
                IF EXISTS (SELECT StreamOffset, EventId FROM @verified EXCEPT
                    SELECT StreamOffset, EventId FROM integration.StorageTransferPublications WHERE DestinationIncarnation = @incarnation)
                    OR EXISTS (SELECT StreamOffset, EventId FROM integration.StorageTransferPublications
                        WHERE DestinationIncarnation = @incarnation EXCEPT SELECT StreamOffset, EventId FROM @verified)
                    THROW 51067, 'The recorded import differs from the verified legacy history', 1;
                SELECT 0;
            END
            ELSE
            BEGIN
                IF EXISTS (SELECT 1 FROM integration.StorageTransferHistoryRepairs WHERE DestinationIncarnation = @incarnation)
                    THROW 51067, 'The previously reconstructed history is missing', 1;
                INSERT integration.StorageTransferPublications (DestinationIncarnation, StreamOffset, EventId)
                    SELECT @incarnation, StreamOffset, EventId FROM @verified;
                DECLARE @inserted int = @@ROWCOUNT;
                INSERT integration.StorageTransferHistoryRepairs (DestinationIncarnation, OriginalSourceIncarnation)
                    VALUES (@incarnation, @source);
                SELECT @inserted;
            END;
            """, sql, tx);
        write.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = authority.Incarnation;
        write.Parameters.Add("@customer", SqlDbType.BigInt).Value = customerId;
        write.Parameters.Add("@destination", SqlDbType.NVarChar, 128).Value = destination;
        write.Parameters.Add("@watermark", SqlDbType.BigInt).Value = seal - 1;
        write.Parameters.Add("@generation", SqlDbType.BigInt).Value = authority.Generation;
        write.Parameters.Add("@scope", SqlDbType.UniqueIdentifier).Value = authority.ScopeId;
        write.Parameters.Add("@vhost", SqlDbType.NVarChar, 128).Value = authority.VirtualHost;
        write.Parameters.Add("@stream", SqlDbType.NVarChar, 128).Value = authority.Stream;
        write.Parameters.Add("@committedAt", SqlDbType.DateTime2).Value = committedAt;
        write.Parameters.Add("@source", SqlDbType.UniqueIdentifier).Value = verified.Authority.Incarnation;
        write.Parameters.Add("@history", SqlDbType.NVarChar, -1).Value = JsonSerializer.Serialize(
            verified.EventIds.Select(item => new { StreamOffset = item.Key, EventId = item.Value }));
        var inserted = (int)(await write.ExecuteScalarAsync(token))!;
        await tx.CommitAsync(token);
        return inserted;
    }

    public async Task<StorageTransferEvidence> CheckAsync(string producer, long previousGeneration,
        long expectedWatermark, StreamSystemConfig successor, CancellationToken token)
    {
        await using var producerLock = await new SqlPublishingIdStore(connectionString).AcquireProducerAsync(producer, token);
        var result = await CheckSourceAsync(producer, previousGeneration, expectedWatermark, successor, token);
        return result.Evidence;
    }

    /// <summary>Returns the verified records in destination offset order, starting with its incarnation marker.</summary>
    public async Task<IReadOnlyList<byte[]>> PrepareDestinationHistoryAsync(string source, long previousGeneration,
        long expectedWatermark, StreamSystemConfig successor, Guid destinationIncarnation, CancellationToken token)
    {
        await using var producerLock = await new SqlPublishingIdStore(connectionString).AcquireProducerAsync(source, token);
        var result = await CheckSourceAsync(source, previousGeneration, expectedWatermark, successor, token);
        if (result.Authority.Incarnation == destinationIncarnation)
            throw new InvalidOperationException("The transfer destination must use a fresh incarnation.");
        var records = new List<byte[]> { StreamEventPositionReader.EncodeIncarnationMarker(destinationIncarnation) };
        for (long offset = 1; offset <= expectedWatermark + 1; offset++)
        {
            // Tracking slots are represented by inert barriers on the fresh Stream, preserving event offsets.
            records.Add(result.Publications.TryGetValue(offset, out var publication)
                ? publication : StreamEventPositionReader.EncodeLookupBarrier(Guid.NewGuid()));
        }
        return records;
    }

    public async Task<StorageTransferEvidence> VerifyAndSwitchAsync(long customerId, string source, long previousGeneration,
        long expectedWatermark, StreamSystemConfig successor, string destination, StreamSystemConfig destinationBroker,
        CancellationToken token)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(customerId);
        if (string.Equals(source, destination, StringComparison.Ordinal))
            throw new ArgumentException("TX14 requires a distinct destination.", nameof(destination));
        var locks = new SqlPublishingIdStore(connectionString);
        var order = new[] { source, destination }.Order(StringComparer.Ordinal).ToArray();
        await using var first = await locks.AcquireProducerAsync(order[0], token);
        await using var second = await locks.AcquireProducerAsync(order[1], token);
        var result = await CheckSourceAsync(source, previousGeneration, expectedWatermark, successor, token);
        var authority = await new SqlStreamPublisherAuthorityStore(connectionString).ReadActiveStreamAsync(destination, token)
            ?? throw new InvalidOperationException("The destination has no active stream authority.");
        if (destinationBroker.VirtualHost != authority.VirtualHost
            || destinationBroker.UserName != RabbitMqPublisherHandoff.OwnerUser(authority.ScopeId, authority.Generation))
            throw new InvalidOperationException("The destination credential does not match the SQL authority.");
        var destinationNode = await handoff.VerifyDestinationWriteFenceAsync(authority, token);
        var broker = await StreamSystem.Create(destinationBroker);
        try
        {
            var reader = new StreamEventPositionReader(broker);
            await reader.VerifyPublicationPrefixAsync(authority.Stream, authority.Incarnation, result.Publications, token);
            if (await broker.QueryOffset(ConsumerReference, authority.Stream) != (ulong)expectedWatermark)
                throw new InvalidOperationException("The destination consumer watermark does not match the verified history.");
            if (await broker.QuerySequence(destination, authority.Stream) != 0)
                throw new InvalidOperationException("The destination already has an active publishing history.");
            await VerifyFenceAsync(result.Authority, previousGeneration, result.Node, token);
            if (await handoff.VerifyDestinationWriteFenceAsync(authority, token) != destinationNode)
                throw new InvalidOperationException("The destination node changed during TX14 preflight.");
            await reader.VerifyLastUserOffsetAsync(authority.Stream, expectedWatermark + 1, token);
            var physicalSlots = await reader.ReadPhysicalSlotsAsync(authority.Stream, token);
            await new StreamRouteRotation(connectionString).SwitchVerifiedAsync(customerId, source, destination,
                authority, result.Evidence, destinationNode, result.EventIds, physicalSlots, token);
        }
        finally { await broker.Close(); }
        await CompleteDestinationGrantAsync(customerId, destination, destinationBroker, token);
        return result.Evidence;
    }

    /// <summary>Completes a committed TX14 cutover after an uncertain or interrupted broker response.</summary>
    public async Task ResumeDestinationPublishingAsync(long customerId, string destination,
        StreamSystemConfig destinationBroker, CancellationToken token)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(customerId);
        await using var producerLock = await new SqlPublishingIdStore(connectionString).AcquireProducerAsync(destination, token);
        await CompleteDestinationGrantAsync(customerId, destination, destinationBroker, token);
    }

    private async Task CompleteDestinationGrantAsync(long customerId, string destination,
        StreamSystemConfig destinationBroker, CancellationToken token)
    {
        await using var sql = new SqlConnection(connectionString);
        await sql.OpenAsync(token);
        await using var tx = (SqlTransaction)await sql.BeginTransactionAsync(IsolationLevel.Serializable, token);
        await using var read = new SqlCommand("""
            SELECT authority.ScopeId, authority.VirtualHost, authority.StreamName, stream.Incarnation,
                authority.Generation, grantRecord.BrokerNode, grantRecord.ConfirmedOffset, grantRecord.PublishingEnabledAt
            FROM integration.AdmissionPublisherRoutes route WITH (UPDLOCK, HOLDLOCK)
            JOIN integration.StreamPublisherAuthorities authority WITH (HOLDLOCK) ON authority.ProducerName = route.ProducerName
            JOIN integration.StreamIncarnations stream WITH (HOLDLOCK) ON stream.ProducerName = route.ProducerName
            JOIN integration.StorageCutoverPublisherGrants grantRecord WITH (UPDLOCK, HOLDLOCK)
                ON grantRecord.DestinationIncarnation = stream.Incarnation AND grantRecord.CustomerId = route.CustomerId
                    AND grantRecord.DestinationGeneration = authority.Generation
            WHERE route.CustomerId = @customer AND route.ProducerName = @destination
                AND (route.PausedAtUtc IS NOT NULL OR grantRecord.PublishingEnabledAt IS NOT NULL)
                AND NOT EXISTS (SELECT 1 FROM integration.StreamPublisherHandoffs WITH (HOLDLOCK)
                    WHERE ProducerName = route.ProducerName AND CompletedAt IS NULL);
            """, sql, tx);
        read.Parameters.Add("@customer", SqlDbType.BigInt).Value = customerId;
        read.Parameters.Add("@destination", SqlDbType.NVarChar, 128).Value = destination;
        ActiveStreamPublisher authority;
        string node;
        long offset;
        bool completed;
        await using (var row = await read.ExecuteReaderAsync(token))
        {
            if (!await row.ReadAsync(token))
                throw new InvalidOperationException("No committed TX14 grant for the current destination authority.");
            authority = new ActiveStreamPublisher(row.GetGuid(0), row.GetString(1), row.GetString(2), row.GetGuid(3), row.GetInt64(4));
            node = row.GetString(5);
            offset = row.GetInt64(6);
            completed = !row.IsDBNull(7);
        }
        if (completed)
        {
            await tx.CommitAsync(token);
            return;
        }
        if (destinationBroker.VirtualHost != authority.VirtualHost
            || destinationBroker.UserName != RabbitMqPublisherHandoff.OwnerUser(authority.ScopeId, authority.Generation))
            throw new InvalidOperationException("The destination credential does not match the SQL authority.");

        var broker = await StreamSystem.Create(destinationBroker);
        try
        {
            var reader = new StreamEventPositionReader(broker);
            await reader.VerifyIncarnationAsync(authority.Stream, authority.Incarnation, token);
            await reader.VerifyLastUserOffsetAsync(authority.Stream, offset + 1, token);
            if (await broker.QueryOffset(ConsumerReference, authority.Stream) != (ulong)offset)
                throw new InvalidOperationException("The destination consumer watermark changed after the SQL cutover.");
            await handoff.GrantDestinationPublishingAsync(authority, node, token);
            await reader.VerifyLastUserOffsetAsync(authority.Stream, offset + 1, token);
        }
        finally { await broker.Close(); }

        await using var finish = new SqlCommand("""
            UPDATE integration.StorageCutoverPublisherGrants SET PublishingEnabledAt = SYSUTCDATETIME()
            WHERE DestinationIncarnation = @incarnation AND PublishingEnabledAt IS NULL;
            UPDATE integration.AdmissionPublisherRoutes SET PausedAtUtc = NULL
            WHERE CustomerId = @customer AND ProducerName = @destination;
            """, sql, tx);
        finish.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = authority.Incarnation;
        finish.Parameters.Add("@customer", SqlDbType.BigInt).Value = customerId;
        finish.Parameters.Add("@destination", SqlDbType.NVarChar, 128).Value = destination;
        await finish.ExecuteNonQueryAsync(token);
        await tx.CommitAsync(token);
    }

    private async Task<(StorageTransferEvidence Evidence, ActiveStreamPublisher Authority, string Node,
        Dictionary<long, byte[]> Publications, Dictionary<long, Guid> EventIds)> CheckSourceAsync(string producer, long previousGeneration,
        long expectedWatermark, StreamSystemConfig successor, CancellationToken token, HistoricalSource? historical = null)
    {
        var authorities = new SqlStreamPublisherAuthorityStore(connectionString);
        var authority = await authorities.ReadActiveStreamAsync(producer, token)
            ?? throw new InvalidOperationException("No active stream authority for TX14.");
        await using var sql = new SqlConnection(connectionString);
        await sql.OpenAsync(token);
        if (historical is not null && authority.CutoverBarrierOffset is not null)
            throw new InvalidOperationException("A legacy reconstruction requires the original, non-imported source.");
        var before = await ReadStateAsync(sql, producer, authority, previousGeneration, token, historical);
        if (before.Events[^1].Offset != expectedWatermark)
            throw new InvalidOperationException("The requested watermark differs from the SQL publication watermark.");
        if (authority.CutoverBarrierOffset is not null && before.Checkpoint != expectedWatermark)
            throw new InvalidOperationException("The previous destination consumer must finish the source history before another transfer.");
        if (successor.VirtualHost != authority.VirtualHost
            || successor.UserName != RabbitMqPublisherHandoff.OwnerUser(authority.ScopeId, authority.Generation))
            throw new InvalidOperationException("The successor credential does not match the SQL authority.");
        await VerifyFenceAsync(authority, previousGeneration, before.Node, token);
        var broker = await StreamSystem.Create(successor);
        var expected = new Dictionary<long, byte[]>();
        try
        {
            var producerProbe = await broker.CreateRawProducer(new RawProducerConfig(authority.Stream) { Reference = producer });
            try
            {
                if (await producerProbe.GetLastPublishingId() != (ulong)before.NativeCount)
                    throw new InvalidOperationException("RabbitMQ publishing watermark differs from SQL.");
            }
            finally { await producerProbe.Close(); }
            var reader = new StreamEventPositionReader(broker);
            var publications = new SqlPublicationStore(connectionString);
            foreach (var item in before.Events)
            {
                var publication = await publications.ReadConfirmedAsync(item.Id, token)
                    ?? throw new InvalidOperationException("A confirmed publication cannot be reconstructed.");
                expected.Add(item.Offset, Encoding.UTF8.GetBytes(publication.Envelope));
            }
            if (historical is null)
                await reader.VerifyPublicationPrefixAsync(authority.Stream, authority.Incarnation, expected, token,
                    authority.CutoverBarrierOffset);
            else
                await reader.VerifyHistoricalSourceAsync(authority.Stream, authority.Incarnation, expected, token);
            if (authority.CutoverBarrierOffset is not null)
            {
                if (await broker.QueryOffset(ConsumerReference, authority.Stream) != (ulong)expectedWatermark)
                    throw new InvalidOperationException("The previous destination RabbitMQ consumer watermark does not match the SQL history.");
            }
            if (authority.CutoverBarrierOffset is not null)
                await reader.VerifyLastUserOffsetAsync(authority.Stream, expectedWatermark + 1, token);
        }
        finally { await broker.Close(); }
        await VerifyFenceAsync(authority, previousGeneration, before.Node, token);
        var after = await ReadStateAsync(sql, producer, authority, previousGeneration, token, historical);
        if (after.Node != before.Node || after.NativeCount != before.NativeCount || after.Checkpoint != before.Checkpoint
            || !after.Events.SequenceEqual(before.Events)
            || await authorities.ReadActiveStreamAsync(producer, token) != authority)
            throw new InvalidOperationException("The source changed during TX14 preflight.");
        return (new(authority.Incarnation, authority.Generation, before.NativeCount, expectedWatermark,
            before.Events.Count), authority, before.Node, expected, before.Events.ToDictionary(item => item.Offset, item => item.Id));
    }

    private async Task VerifyFenceAsync(ActiveStreamPublisher authority, long prior, string node, CancellationToken token)
    {
        if (await handoff.VerifyCompletedTransferAsync(authority.ScopeId, prior, authority.VirtualHost, authority.Stream, token) != node)
            throw new InvalidOperationException("Live RabbitMQ fencing evidence does not match the SQL handoff.");
    }

    internal static async Task<(string Node, List<(Guid Id, long Offset)> Events, int NativeCount, long? Checkpoint)> ReadStateAsync(SqlConnection sql,
        string producer, ActiveStreamPublisher authority, long prior, CancellationToken token, HistoricalSource? historical = null)
    {
        await using var tx = (SqlTransaction)await sql.BeginTransactionAsync(IsolationLevel.Serializable, token);
        await using var command = new SqlCommand("""
            IF (@historicalCustomer IS NULL AND NOT EXISTS
                (SELECT 1 FROM integration.AdmissionPublisherRoutes WHERE ProducerName = @producer))
                OR EXISTS (SELECT 1 FROM integration.AdmissionPublisherRoutes WHERE ProducerName = @producer AND PausedAtUtc IS NULL)
                THROW 51063, 'Pause every admission route for the source producer', 1;
            IF @historicalCustomer IS NOT NULL AND (
                EXISTS (SELECT 1 FROM integration.AdmissionPublisherRoutes
                        WHERE ProducerName = @producer AND CustomerId = @historicalCustomer)
                OR NOT EXISTS (
                    SELECT 1 FROM integration.StreamRelayAssignments a
                    JOIN integration.PublicationConfirmations c ON c.EventId = a.EventId
                    JOIN integration.OutboxEvents o ON o.EventId = a.EventId
                    JOIN messaging.Submissions s ON s.Id = o.SubmissionId
                    WHERE a.ProducerName = @producer AND s.CustomerId = @historicalCustomer)
                OR EXISTS (SELECT 1 FROM integration.PublicationConfirmations
                    WHERE StreamIncarnation = @incarnation AND ConfirmedAt > @cutoverAt))
                THROW 51067, 'SQL cannot establish this historical source for the completed cutover', 1;
            IF EXISTS (
                SELECT 1 FROM integration.StreamRelayAssignments a
                JOIN integration.OutboxEvents o ON o.EventId = a.EventId
                LEFT JOIN integration.PublicationConfirmations c ON c.EventId = a.EventId
                LEFT JOIN integration.StreamPublishingIds i ON i.EventId = a.EventId
                WHERE a.ProducerName = @producer AND (o.PublishedAt IS NULL OR c.EventId IS NULL
                    OR c.ConfirmedAt <> o.PublishedAt OR c.StreamIncarnation <> @incarnation OR c.StreamPartition <> @stream
                    OR i.EventId IS NULL OR i.ProducerName <> @producer))
                THROW 51061, 'Drain the source Outbox and reconcile publication evidence', 1;
            IF EXISTS (SELECT 1 FROM integration.StreamPublishingIds i
                LEFT JOIN integration.StreamRelayAssignments a ON a.EventId = i.EventId AND a.ProducerName = i.ProducerName
                WHERE i.ProducerName = @producer AND a.EventId IS NULL)
                THROW 51061, 'Unmatched source publishing identity', 1;
            IF EXISTS (SELECT 1 FROM integration.PublicationConfirmations c
                LEFT JOIN integration.StreamRelayAssignments a ON a.EventId = c.EventId AND a.ProducerName = @producer
                WHERE c.StreamIncarnation = @incarnation AND c.StreamPartition = @stream AND a.EventId IS NULL)
                THROW 51061, 'Unassigned publication evidence in the source incarnation', 1;
            SELECT h.BrokerNode FROM integration.StreamPublisherHandoffs h
            JOIN integration.StreamPublisherAuthorities a ON h.ProducerName = a.ProducerName
            WHERE h.ProducerName = @producer AND h.FromGeneration = @prior AND h.CompletedAt IS NOT NULL
              AND a.Generation = @prior + 1 AND a.Generation = @generation AND a.ScopeId = @scope;
            SELECT TOP (10000) i.PublishingId, i.EventId, c.StreamOffset
            FROM integration.StreamPublishingIds i JOIN integration.PublicationConfirmations c ON c.EventId = i.EventId
            WHERE i.ProducerName = @producer ORDER BY i.PublishingId;
            SELECT h.EventId, h.StreamOffset
            FROM integration.StorageTransferPublications h
            JOIN integration.StorageCutoverPublisherGrants g ON g.DestinationIncarnation = h.DestinationIncarnation
            WHERE h.DestinationIncarnation = @incarnation AND g.PublishingEnabledAt IS NOT NULL
            ORDER BY h.StreamOffset;
            SELECT CommittedOffset FROM integration.StorageConsumerCheckpoints
            WHERE Incarnation = @incarnation AND EffectsCommitted = 1;
            """, sql, tx);
        command.Parameters.Add("@producer", SqlDbType.NVarChar, 128).Value = producer;
        command.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = authority.Incarnation;
        command.Parameters.Add("@stream", SqlDbType.NVarChar, 128).Value = authority.Stream;
        command.Parameters.Add("@prior", SqlDbType.BigInt).Value = prior;
        command.Parameters.Add("@generation", SqlDbType.BigInt).Value = authority.Generation;
        command.Parameters.Add("@scope", SqlDbType.UniqueIdentifier).Value = authority.ScopeId;
        command.Parameters.Add("@historicalCustomer", SqlDbType.BigInt).Value = (object?)historical?.CustomerId ?? DBNull.Value;
        command.Parameters.Add("@cutoverAt", SqlDbType.DateTime2).Value = (object?)historical?.CommittedAt ?? DBNull.Value;
        string node;
        var events = new List<(Guid Id, long Offset)>();
        var imported = new List<(Guid Id, long Offset)>();
        long? checkpoint;
        await using (var row = await command.ExecuteReaderAsync(token))
        {
            if (!await row.ReadAsync(token))
                throw new InvalidOperationException("A completed fenced handoff is required.");
            node = row.GetString(0);
            await row.NextResultAsync(token);
            var last = authority.CutoverBarrierOffset ?? 0;
            while (await row.ReadAsync(token))
            {
                var offset = row.GetInt64(2);
                if (row.GetInt64(0) != events.Count + 1 || offset <= last || offset >= 9999)
                    throw new InvalidOperationException("The SQL watermark has a gap or exceeds the supported window.");
                events.Add((row.GetGuid(1), offset));
                last = offset;
            }
            if (events.Count == 0) throw new InvalidOperationException("No confirmed publication watermark.");
            await row.NextResultAsync(token);
            while (await row.ReadAsync(token))
                imported.Add((row.GetGuid(0), row.GetInt64(1)));
            if (authority.CutoverBarrierOffset is long seal
                && (imported.Count == 0 || imported[^1].Offset != seal - 1))
                throw new InvalidOperationException("The prior TX14 cutover has no complete recorded import history.");
            await row.NextResultAsync(token);
            checkpoint = await row.ReadAsync(token) ? row.GetInt64(0) : null;
        }
        await tx.CommitAsync(token);
        var nativeCount = events.Count;
        imported.AddRange(events);
        if (imported.Select(item => item.Id).Distinct().Count() != imported.Count)
            throw new InvalidOperationException("A publication occurs more than once in the TX14 history.");
        return (node, imported, nativeCount, checkpoint);
    }

    internal sealed record HistoricalSource(long CustomerId, DateTime CommittedAt);
}
