using System.Data;
using Microsoft.Data.SqlClient;
using RabbitMQ.Stream.Client;

namespace SmsGateway.Infrastructure;

public sealed class StreamRelayCapacityException() : InvalidOperationException("The TX02 journal capacity has been reserved.");
public sealed class StreamByteCapacityException() : InvalidOperationException("The TX14 byte observation or capacity is unavailable.");

public sealed class SqlStreamRelayBudget(string connectionString)
{
    public async Task ReserveAttemptAsync(string producer, ActiveStreamPublisher authority, Guid eventId, CancellationToken token)
        => await ReserveAttemptAsync(producer, authority, eventId, null, null, token);

    internal async Task ReserveAttemptAsync(string producer, ActiveStreamPublisher authority, Guid eventId,
        int? physicalSlots, int? payloadBytes, CancellationToken token)
    {
        var physical = authority.CutoverBarrierOffset is not null;
        if (physical != physicalSlots.HasValue)
            throw new InvalidOperationException("The TX14 publication requires a physical capacity observation.");
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        if (physicalSlots is int observed)
            await ReconcileAsync(connection, producer, authority, observed, token);
        await using var tx = physical ? (SqlTransaction)await connection.BeginTransactionAsync(IsolationLevel.Serializable, token) : null;
        await using var command = new SqlCommand("""
            SET NOCOUNT ON;
            UPDATE budget SET Reserved += @cost
            FROM integration.StreamRelayBudgets budget
            JOIN integration.StreamIncarnations stream WITH (HOLDLOCK) ON stream.Incarnation = budget.Incarnation
            JOIN integration.StreamPublisherAuthorities owner WITH (HOLDLOCK) ON owner.ProducerName = stream.ProducerName
            JOIN integration.StreamRelayAssignments a WITH (HOLDLOCK) ON a.ProducerName = owner.ProducerName
            JOIN integration.OutboxEvents o WITH (HOLDLOCK) ON o.EventId = a.EventId
            WHERE budget.Incarnation = @incarnation AND owner.ProducerName = @producer
              AND owner.Generation = @generation AND o.EventId = @event AND o.PublishedAt IS NULL
              AND o.EventType = 'AdmissionRecorded' AND budget.Reserved <= budget.Capacity - @cost
              AND (@cost = 2 OR budget.PhysicalBudgetReady = 1)
              AND NOT EXISTS (SELECT 1 FROM integration.StreamPublisherHandoffs WITH (HOLDLOCK)
                  WHERE ProducerName = @producer AND CompletedAt IS NULL);
            IF @@ROWCOUNT = 1 SELECT 1;
            ELSE IF EXISTS (SELECT 1 FROM integration.StreamRelayBudgets
                WHERE Incarnation = @incarnation AND Reserved > Capacity - @cost) SELECT 0;
            ELSE SELECT -1;
            """, connection, tx);
        command.Parameters.Add("@producer", SqlDbType.NVarChar, 128).Value = producer;
        command.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = authority.Incarnation;
        command.Parameters.Add("@generation", SqlDbType.BigInt).Value = authority.Generation;
        command.Parameters.Add("@event", SqlDbType.UniqueIdentifier).Value = eventId;
        command.Parameters.Add("@cost", SqlDbType.Int).Value = physical ? 4 : 2;
        switch ((int?)await command.ExecuteScalarAsync(token))
        {
            case 1: break;
            case 0: throw new StreamRelayCapacityException();
            default: throw new InvalidOperationException("TX02 requires a current authority, an assigned pending event and a provisioned stream budget.");
        }
        if (tx is null)
            return;
        await using var bytes = new SqlCommand("""
            SET NOCOUNT ON;
            DECLARE @slot int, @available bigint;
            SELECT @slot = SlotBytes, @available = AvailableBytes
            FROM integration.StreamByteHeadroom(@incarnation, @generation);
            IF @slot IS NOT NULL AND (@payload IS NULL OR @payload + 1024 > @slot OR @available < 4 * @slot)
                SELECT 0;
            ELSE
            BEGIN
                UPDATE integration.StreamByteBudgets SET ReservedBytes += 4 * @slot WHERE Incarnation = @incarnation;
                SELECT 1;
            END;
            """, connection, tx);
        bytes.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = authority.Incarnation;
        bytes.Parameters.Add("@generation", SqlDbType.BigInt).Value = authority.Generation;
        bytes.Parameters.Add("@payload", SqlDbType.Int).Value = (object?)payloadBytes ?? DBNull.Value;
        if ((int?)await bytes.ExecuteScalarAsync(token) != 1)
            throw new StreamByteCapacityException();
        await tx.CommitAsync(token);
    }

    public async Task ReconcileDestinationAsync(string producer, StreamSystemConfig config, CancellationToken token)
    {
        await using var owner = await new SqlPublishingIdStore(connectionString).AcquireProducerAsync(producer, token);
        var authority = await new SqlStreamPublisherAuthorityStore(connectionString).ReadActiveStreamAsync(producer, token);
        if (authority?.CutoverBarrierOffset is null || config.VirtualHost != authority.VirtualHost
            || config.UserName != RabbitMqPublisherHandoff.OwnerUser(authority.ScopeId, authority.Generation))
            throw new InvalidOperationException("Physical capacity reconciliation requires the current TX14 destination credential.");
        var broker = await StreamSystem.Create(config);
        try
        {
            var reader = new StreamEventPositionReader(broker);
            await reader.VerifyIncarnationAsync(authority.Stream, authority.Incarnation, token);
            var physical = await reader.ReadPhysicalSlotsAsync(authority.Stream, token);
            await using var db = new SqlConnection(connectionString);
            await db.OpenAsync(token);
            await ReconcileAsync(db, producer, authority, physical, token);
        }
        finally { await broker.Close(); }
    }

    private static async Task ReconcileAsync(SqlConnection db, string producer, ActiveStreamPublisher authority,
        int physicalSlots, CancellationToken token)
    {
        await using var command = new SqlCommand("""
            UPDATE budget SET Reserved = LEAST(Capacity, GREATEST(Reserved, @observed)), PhysicalBudgetReady = 1
            FROM integration.StreamRelayBudgets budget
            JOIN integration.StreamIncarnations stream WITH (HOLDLOCK) ON stream.Incarnation = budget.Incarnation
            JOIN integration.StreamPublisherAuthorities owner WITH (HOLDLOCK) ON owner.ProducerName = stream.ProducerName
            WHERE budget.Incarnation = @incarnation AND owner.ProducerName = @producer AND owner.Generation = @generation
                AND NOT EXISTS (SELECT 1 FROM integration.StreamPublisherHandoffs WITH (HOLDLOCK)
                    WHERE ProducerName = @producer AND CompletedAt IS NULL);
            """, db);
        command.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = authority.Incarnation;
        command.Parameters.Add("@producer", SqlDbType.NVarChar, 128).Value = producer;
        command.Parameters.Add("@generation", SqlDbType.BigInt).Value = authority.Generation;
        command.Parameters.Add("@observed", SqlDbType.Int).Value = physicalSlots;
        if (await command.ExecuteNonQueryAsync(token) != 1)
            throw new InvalidOperationException("The TX14 budget authority changed during observation.");
    }

    internal static async Task ReserveTrackingAsync(SqlConnection db, SqlTransaction tx, string producer,
        ActiveStreamPublisher authority, int physicalSlots, CancellationToken token)
    {
        await using var command = new SqlCommand("""
            SET NOCOUNT ON;
            DECLARE @floor int, @capacity int, @replay int, @pending bigint = 0;
            SELECT @floor = GREATEST(Reserved, @observed), @capacity = Capacity, @replay = ReplayAllowance
            FROM integration.StreamRelayBudgets WITH (UPDLOCK, HOLDLOCK) WHERE Incarnation = @incarnation;
            IF NOT EXISTS (
                SELECT 1 FROM integration.StreamPublisherAuthorities WITH (HOLDLOCK)
                WHERE ProducerName = @producer AND Generation = @generation
                AND NOT EXISTS (SELECT 1 FROM integration.StreamPublisherHandoffs WITH (HOLDLOCK)
                    WHERE ProducerName = @producer AND CompletedAt IS NULL))
                THROW 51065, 'The TX14 tracking authority changed', 1;
            IF @afterCutover = 1
            BEGIN
                SELECT @pending = COUNT_BIG(*)
                FROM integration.StreamRelayAssignments a WITH (HOLDLOCK)
                JOIN integration.OutboxEvents o WITH (HOLDLOCK) ON o.EventId = a.EventId
                WHERE a.ProducerName = @producer AND o.PublishedAt IS NULL;
            END;
            IF @floor IS NULL OR @floor + 2 + CASE WHEN @afterCutover = 1 THEN 4 * (@pending + @replay) ELSE 0 END > @capacity
                SELECT 0;
            ELSE
            BEGIN
                DECLARE @slot int, @available bigint;
                SELECT @slot = SlotBytes, @available = AvailableBytes
                FROM integration.StreamByteHeadroom(@incarnation, @generation);
                IF @slot IS NOT NULL AND @available < @slot * (2 + 4 * (@pending + @replay))
                    SELECT 2;
                ELSE
                BEGIN
                    UPDATE integration.StreamRelayBudgets SET Reserved = @floor + 2 WHERE Incarnation = @incarnation;
                    UPDATE integration.StreamByteBudgets SET ReservedBytes += 2 * @slot WHERE Incarnation = @incarnation;
                    SELECT 1;
                END;
            END;
            """, db, tx);
        command.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = authority.Incarnation;
        command.Parameters.Add("@producer", SqlDbType.NVarChar, 128).Value = producer;
        command.Parameters.Add("@generation", SqlDbType.BigInt).Value = authority.Generation;
        command.Parameters.Add("@observed", SqlDbType.Int).Value = physicalSlots;
        command.Parameters.Add("@afterCutover", SqlDbType.Bit).Value = authority.CutoverBarrierOffset is not null;
        switch ((int?)await command.ExecuteScalarAsync(token))
        {
            case 1: return;
            case 2: throw new StreamByteCapacityException();
            default: throw new StreamRelayCapacityException();
        }
    }
}
