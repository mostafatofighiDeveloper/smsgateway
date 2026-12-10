using System.Data;
using Microsoft.Data.SqlClient;

namespace SmsGateway.Infrastructure;

public sealed class StreamRelayCapacityException() : InvalidOperationException("The TX02 journal capacity has been reserved.");

public sealed class SqlStreamRelayBudget(string connectionString)
{
    public async Task ReserveAttemptAsync(string producer, ActiveStreamPublisher authority, Guid eventId, CancellationToken token)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var command = new SqlCommand("""
            SET NOCOUNT ON;
            UPDATE budget SET Reserved += 2
            FROM integration.StreamRelayBudgets budget
            JOIN integration.StreamIncarnations stream WITH (HOLDLOCK) ON stream.Incarnation = budget.Incarnation
            JOIN integration.StreamPublisherAuthorities owner WITH (HOLDLOCK) ON owner.ProducerName = stream.ProducerName
            JOIN integration.StreamRelayAssignments a WITH (HOLDLOCK) ON a.ProducerName = owner.ProducerName
            JOIN integration.OutboxEvents o WITH (HOLDLOCK) ON o.EventId = a.EventId
            WHERE budget.Incarnation = @incarnation AND owner.ProducerName = @producer
              AND owner.Generation = @generation AND o.EventId = @event AND o.PublishedAt IS NULL
              AND o.EventType = 'AdmissionRecorded' AND budget.Reserved <= budget.Capacity - 2
              AND NOT EXISTS (SELECT 1 FROM integration.StreamPublisherHandoffs WITH (HOLDLOCK)
                  WHERE ProducerName = @producer AND CompletedAt IS NULL);
            IF @@ROWCOUNT = 1 SELECT 1;
            ELSE IF EXISTS (SELECT 1 FROM integration.StreamRelayBudgets
                WHERE Incarnation = @incarnation AND Reserved > Capacity - 2) SELECT 0;
            ELSE SELECT -1;
            """, connection);
        command.Parameters.Add("@producer", SqlDbType.NVarChar, 128).Value = producer;
        command.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = authority.Incarnation;
        command.Parameters.Add("@generation", SqlDbType.BigInt).Value = authority.Generation;
        command.Parameters.Add("@event", SqlDbType.UniqueIdentifier).Value = eventId;
        switch ((int?)await command.ExecuteScalarAsync(token))
        {
            case 1: return;
            case 0: throw new StreamRelayCapacityException();
            default: throw new InvalidOperationException("TX02 requires a current authority, an assigned pending event and a provisioned stream budget.");
        }
    }
}
