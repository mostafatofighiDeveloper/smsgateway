using System.Data;
using Microsoft.Data.SqlClient;
using RabbitMQ.Stream.Client;

namespace SmsGateway.Infrastructure;

public sealed record StorageTransferEvidence(Guid Incarnation, long Generation, long PublishingId, long Offset, int ConfirmedEvents);

/// <summary>Verifies the paused source and its confirmed publication watermark after a fenced publisher handoff.</summary>
public sealed class StorageTransferPreflight(string connectionString, RabbitMqPublisherHandoff handoff)
{
    public async Task<StorageTransferEvidence> CheckAsync(string producer, long previousGeneration,
        long expectedWatermark, StreamSystemConfig successor, CancellationToken token)
    {
        await using var producerLock = await new SqlPublishingIdStore(connectionString).AcquireProducerAsync(producer, token);
        var authorities = new SqlStreamPublisherAuthorityStore(connectionString);
        var authority = await authorities.ReadActiveStreamAsync(producer, token)
            ?? throw new InvalidOperationException("No active stream authority for TX14.");
        await using var sql = new SqlConnection(connectionString);
        await sql.OpenAsync(token);
        var before = await ReadStateAsync(sql, producer, authority, previousGeneration, token);
        if (before.Events[^1].Offset != expectedWatermark)
            throw new InvalidOperationException("The requested watermark differs from the SQL publication watermark.");
        if (successor.VirtualHost != authority.VirtualHost
            || successor.UserName != RabbitMqPublisherHandoff.OwnerUser(authority.ScopeId, authority.Generation))
            throw new InvalidOperationException("The successor credential does not match the SQL authority.");
        await VerifyFenceAsync(authority, previousGeneration, before.Node, token);
        var broker = await StreamSystem.Create(successor);
        try
        {
            var producerProbe = await broker.CreateRawProducer(new RawProducerConfig(authority.Stream) { Reference = producer });
            try
            {
                if (await producerProbe.GetLastPublishingId() != (ulong)before.Events.Count)
                    throw new InvalidOperationException("RabbitMQ publishing watermark differs from SQL.");
            }
            finally { await producerProbe.Close(); }
            var reader = new StreamEventPositionReader(broker);
            var publications = new SqlPublicationStore(connectionString);
            var expected = new Dictionary<long, byte[]>();
            foreach (var item in before.Events)
            {
                var publication = await publications.ReadConfirmedAsync(item.Id, token)
                    ?? throw new InvalidOperationException("A confirmed publication cannot be reconstructed.");
                expected.Add(item.Offset, System.Text.Encoding.UTF8.GetBytes(publication.Envelope));
            }
            await reader.VerifyPublicationPrefixAsync(authority.Stream, authority.Incarnation, expected, token);
        }
        finally { await broker.Close(); }
        await VerifyFenceAsync(authority, previousGeneration, before.Node, token);
        var after = await ReadStateAsync(sql, producer, authority, previousGeneration, token);
        if (after.Node != before.Node || !after.Events.SequenceEqual(before.Events)
            || await authorities.ReadActiveStreamAsync(producer, token) != authority)
            throw new InvalidOperationException("The source changed during TX14 preflight.");
        return new(authority.Incarnation, authority.Generation, before.Events.Count, expectedWatermark, before.Events.Count);
    }

    private async Task VerifyFenceAsync(ActiveStreamPublisher authority, long prior, string node, CancellationToken token)
    {
        if (await handoff.VerifyCompletedTransferAsync(authority.ScopeId, prior, authority.VirtualHost, authority.Stream, token) != node)
            throw new InvalidOperationException("Live RabbitMQ fencing evidence does not match the SQL handoff.");
    }

    private static async Task<(string Node, List<(Guid Id, long Offset)> Events)> ReadStateAsync(SqlConnection sql,
        string producer, ActiveStreamPublisher authority, long prior, CancellationToken token)
    {
        await using var tx = (SqlTransaction)await sql.BeginTransactionAsync(IsolationLevel.Serializable, token);
        await using var command = new SqlCommand("""
            IF NOT EXISTS (SELECT 1 FROM integration.AdmissionPublisherRoutes WHERE ProducerName = @producer)
                OR EXISTS (SELECT 1 FROM integration.AdmissionPublisherRoutes WHERE ProducerName = @producer AND PausedAtUtc IS NULL)
                THROW 51063, 'Pause every admission route for the source producer', 1;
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
            """, sql, tx);
        command.Parameters.Add("@producer", SqlDbType.NVarChar, 128).Value = producer;
        command.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = authority.Incarnation;
        command.Parameters.Add("@stream", SqlDbType.NVarChar, 128).Value = authority.Stream;
        command.Parameters.Add("@prior", SqlDbType.BigInt).Value = prior;
        command.Parameters.Add("@generation", SqlDbType.BigInt).Value = authority.Generation;
        command.Parameters.Add("@scope", SqlDbType.UniqueIdentifier).Value = authority.ScopeId;
        string node;
        var events = new List<(Guid Id, long Offset)>();
        await using (var row = await command.ExecuteReaderAsync(token))
        {
            if (!await row.ReadAsync(token))
                throw new InvalidOperationException("A completed fenced handoff is required.");
            node = row.GetString(0);
            await row.NextResultAsync(token);
            long last = 0;
            while (await row.ReadAsync(token))
            {
                var offset = row.GetInt64(2);
                if (row.GetInt64(0) != events.Count + 1 || offset <= last || offset >= 9999)
                    throw new InvalidOperationException("The SQL watermark has a gap or exceeds the supported window.");
                events.Add((row.GetGuid(1), offset));
                last = offset;
            }
            if (events.Count == 0) throw new InvalidOperationException("No confirmed publication watermark.");
        }
        await tx.CommitAsync(token);
        return (node, events);
    }
}
