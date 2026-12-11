using System.Data;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using RabbitMQ.Stream.Client;

namespace SmsGateway.Infrastructure;

public sealed class StreamRouteRotation(string connectionString)
{
    public async Task PauseAsync(long customerId, string expectedProducer, CancellationToken token)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(customerId);
        ValidateProducer(expectedProducer);
        await using var db = new SqlConnection(connectionString);
        await db.OpenAsync(token);
        await using var command = new SqlCommand("""
            UPDATE integration.AdmissionPublisherRoutes SET PausedAtUtc = COALESCE(PausedAtUtc, SYSUTCDATETIME())
            WHERE CustomerId = @customer AND ProducerName = @expected;
            IF @@ROWCOUNT <> 1 THROW 51060, 'The current publication route changed', 1;
            """, db);
        command.Parameters.Add("@customer", SqlDbType.BigInt).Value = customerId;
        command.Parameters.Add("@expected", SqlDbType.NVarChar, 128).Value = expectedProducer;
        await command.ExecuteNonQueryAsync(token);
    }

    public async Task SwitchAsync(long customerId, string expectedProducer, string destinationProducer,
        StreamSystemConfig destinationBroker, CancellationToken token)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(customerId);
        ValidateProducer(expectedProducer);
        ValidateProducer(destinationProducer);
        if (expectedProducer == destinationProducer)
            throw new ArgumentException("The destination must be a different producer.");

        var authorities = new SqlStreamPublisherAuthorityStore(connectionString);
        var destination = await authorities.ReadActiveStreamAsync(destinationProducer, token)
            ?? throw new InvalidOperationException("The destination has no active, registered stream.");
        if (destinationBroker.VirtualHost != destination.VirtualHost
            || destinationBroker.UserName != RabbitMqPublisherHandoff.OwnerUser(destination.ScopeId, destination.Generation))
            throw new InvalidOperationException("The broker account does not match the destination authority.");

        token.ThrowIfCancellationRequested();
        var broker = await StreamSystem.Create(destinationBroker);
        try
        {
            await new StreamEventPositionReader(broker).VerifyIncarnationAsync(destination.Stream, destination.Incarnation, token);
        }
        finally { await broker.Close(); }

        await SwitchCoreAsync(customerId, expectedProducer, destinationProducer, destination, null, null, null, null, token);
    }

    internal Task SwitchVerifiedAsync(long customerId, string expectedProducer, string destinationProducer,
        ActiveStreamPublisher destination, StorageTransferEvidence evidence, string destinationNode,
        IReadOnlyDictionary<long, Guid> history, int physicalSlots, CancellationToken token) =>
        SwitchCoreAsync(customerId, expectedProducer, destinationProducer, destination, evidence, destinationNode, history, physicalSlots, token);

    private async Task SwitchCoreAsync(long customerId, string expectedProducer, string destinationProducer,
        ActiveStreamPublisher destination, StorageTransferEvidence? evidence, string? destinationNode,
        IReadOnlyDictionary<long, Guid>? history, int? physicalSlots, CancellationToken token)
    {
        await using var db = new SqlConnection(connectionString);
        await db.OpenAsync(token);
        await using var command = new SqlCommand("""
            SET XACT_ABORT ON;
            BEGIN TRANSACTION;
            DECLARE @actual nvarchar(128), @pausedAt datetime2(3);
            SELECT @actual = ProducerName, @pausedAt = PausedAtUtc
            FROM integration.AdmissionPublisherRoutes WITH (XLOCK, HOLDLOCK)
            WHERE CustomerId = @customer;
            IF @actual IS NULL OR @actual COLLATE Latin1_General_100_BIN2 <> @expected
                THROW 51060, 'The current publication route changed', 1;
            IF @pausedAt IS NULL THROW 51063, 'Pause admission before rotating the stream', 1;
            IF EXISTS (
                SELECT 1 FROM integration.StorageCutoverPublisherGrants WITH (UPDLOCK, HOLDLOCK)
                WHERE CustomerId = @customer AND PublishingEnabledAt IS NULL)
                THROW 51066, 'Resolve the pending TX14 publisher grant before rotating the stream', 1;
            IF @sourceIncarnation IS NULL AND EXISTS (
                SELECT 1 FROM integration.StreamPublisherHandoffs WITH (HOLDLOCK)
                WHERE ProducerName = @expected)
                THROW 51064, 'A handed-off source requires verified TX14 cutover', 1;
            IF @sourceIncarnation IS NOT NULL
            BEGIN
                IF NOT EXISTS (
                    SELECT 1 FROM integration.StreamPublisherAuthorities a WITH (HOLDLOCK)
                    JOIN integration.StreamIncarnations i WITH (HOLDLOCK) ON i.ProducerName = a.ProducerName
                    WHERE a.ProducerName = @expected AND i.Incarnation = @sourceIncarnation AND a.Generation = @sourceGeneration
                    AND NOT EXISTS (SELECT 1 FROM integration.StreamPublisherHandoffs WITH (HOLDLOCK)
                                    WHERE ProducerName = @expected AND CompletedAt IS NULL)
                ) OR EXISTS (
                    SELECT 1 FROM integration.AdmissionPublisherRoutes WITH (UPDLOCK, HOLDLOCK)
                    WHERE (ProducerName = @expected AND PausedAtUtc IS NULL) OR ProducerName = @destination
                ) OR EXISTS (
                    SELECT 1 FROM integration.StreamRelayAssignments WITH (HOLDLOCK) WHERE ProducerName = @destination
                ) OR EXISTS (
                    SELECT 1 FROM integration.StreamPublishingIds WITH (HOLDLOCK) WHERE ProducerName = @destination
                ) OR NOT EXISTS (
                    SELECT 1 FROM integration.StorageConsumerCheckpoints WITH (HOLDLOCK)
                    WHERE Incarnation = @incarnation AND CommittedOffset = @watermark AND EffectsCommitted = 1
                ) THROW 51064, 'TX14 destination checkpoint, capacity or source fencing state is invalid', 1;
                UPDATE integration.StreamRelayBudgets
                SET Reserved = GREATEST(Reserved, @physicalSlots), PhysicalBudgetReady = 1
                WHERE Incarnation = @incarnation AND @physicalSlots >= @watermark + 2
                    AND GREATEST(Reserved, @physicalSlots) <= Capacity - 4 * (1 + ReplayAllowance);
                IF @@ROWCOUNT <> 1
                    THROW 51064, 'TX14 cannot preserve one publication and the configured replay headroom', 1;
            END;
            IF EXISTS (
                SELECT 1 FROM messaging.Submissions s WITH (HOLDLOCK)
                JOIN integration.OutboxEvents o WITH (HOLDLOCK) ON o.SubmissionId = s.Id
                WHERE s.CustomerId = @customer AND o.EventType = 'AdmissionRecorded' AND o.PublishedAt IS NULL
            ) THROW 51061, 'Pending admission Outbox events block stream rotation', 1;
            IF NOT EXISTS (
                SELECT 1 FROM integration.StreamPublisherAuthorities a WITH (HOLDLOCK)
                JOIN integration.StreamIncarnations i WITH (HOLDLOCK) ON i.ProducerName = a.ProducerName
                JOIN integration.StreamRelayBudgets b WITH (HOLDLOCK) ON b.Incarnation = i.Incarnation
                WHERE a.ProducerName = @destination AND a.ScopeId = @scope AND a.Generation = @generation
                  AND a.StreamName = @stream AND a.VirtualHost = @vhost
                  AND i.Incarnation = @incarnation AND b.Reserved <= b.Capacity - 2
                  AND NOT EXISTS (SELECT 1 FROM integration.StreamPublisherHandoffs WITH (HOLDLOCK)
                    WHERE ProducerName = a.ProducerName AND CompletedAt IS NULL)
            ) THROW 51062, 'Destination authority or capacity could not be verified', 1;
            IF @sourceIncarnation IS NOT NULL
            BEGIN
                INSERT integration.StorageCutoverPublisherGrants
                    (DestinationIncarnation, CustomerId, DestinationGeneration, ConfirmedOffset, BrokerNode)
                VALUES (@incarnation, @customer, @generation, @watermark, @node);
                INSERT integration.StorageTransferPublications (DestinationIncarnation, StreamOffset, EventId)
                SELECT @incarnation, item.StreamOffset, item.EventId
                FROM OPENJSON(@history) WITH (StreamOffset bigint, EventId uniqueidentifier) item;
            END;
            UPDATE integration.AdmissionPublisherRoutes SET ProducerName = @destination,
                PausedAtUtc = CASE WHEN @sourceIncarnation IS NOT NULL THEN @pausedAt END
                WHERE CustomerId = @customer;
            COMMIT;
            """, db);
        command.Parameters.Add("@customer", SqlDbType.BigInt).Value = customerId;
        command.Parameters.Add("@expected", SqlDbType.NVarChar, 128).Value = expectedProducer;
        command.Parameters.Add("@destination", SqlDbType.NVarChar, 128).Value = destinationProducer;
        command.Parameters.Add("@scope", SqlDbType.UniqueIdentifier).Value = destination.ScopeId;
        command.Parameters.Add("@generation", SqlDbType.BigInt).Value = destination.Generation;
        command.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = destination.Incarnation;
        command.Parameters.Add("@stream", SqlDbType.NVarChar, 128).Value = destination.Stream;
        command.Parameters.Add("@vhost", SqlDbType.NVarChar, 128).Value = destination.VirtualHost;
        command.Parameters.Add("@sourceIncarnation", SqlDbType.UniqueIdentifier).Value = (object?)evidence?.Incarnation ?? DBNull.Value;
        command.Parameters.Add("@sourceGeneration", SqlDbType.BigInt).Value = (object?)evidence?.Generation ?? DBNull.Value;
        command.Parameters.Add("@watermark", SqlDbType.BigInt).Value = (object?)evidence?.Offset ?? DBNull.Value;
        command.Parameters.Add("@node", SqlDbType.NVarChar, 255).Value = (object?)destinationNode ?? DBNull.Value;
        command.Parameters.Add("@physicalSlots", SqlDbType.Int).Value = (object?)physicalSlots ?? DBNull.Value;
        command.Parameters.Add("@history", SqlDbType.NVarChar, -1).Value = history is null ? DBNull.Value
            : JsonSerializer.Serialize(history.Select(entry => new { StreamOffset = entry.Key, EventId = entry.Value }));
        await command.ExecuteNonQueryAsync(token);
    }

    private static void ValidateProducer(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        if (name.Length > 128 || name != name.Trim())
            throw new ArgumentException("A valid producer name is required.", nameof(name));
    }
}
