using System.Data;
using Microsoft.Data.SqlClient;

namespace SmsGateway.Infrastructure;

/// <summary>Registers a provider acceptance identity; the caller must supply durable TX06 evidence.</summary>
public sealed class SqlProviderCorrelationStore(string connectionString)
{
    public async Task RegisterAcceptedAsync(Guid attemptId, long partId, string providerAccount,
        string externalId, Guid acceptedEvidenceId, DateTime acceptedAt, CancellationToken token)
    {
        if (attemptId == Guid.Empty || acceptedEvidenceId == Guid.Empty || partId <= 0
            || string.IsNullOrWhiteSpace(providerAccount) || providerAccount.Length > 128
            || providerAccount.Any(c => c is < '!' or > '~')
            || string.IsNullOrWhiteSpace(externalId) || externalId.Length > 128
            || externalId.Any(c => c is < '!' or > '~')
            || acceptedAt.Kind != DateTimeKind.Utc)
            throw new ArgumentException("Invalid accepted attempt correlation.");
        acceptedAt = acceptedAt.AddTicks(-(acceptedAt.Ticks % TimeSpan.TicksPerMillisecond));
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var command = new SqlCommand("""
            SET XACT_ABORT ON;
            BEGIN TRAN;
            IF NOT EXISTS (SELECT 1 FROM integration.ProviderAttemptCorrelations WITH (UPDLOCK, HOLDLOCK)
                           WHERE AttemptId = @attempt)
                INSERT integration.ProviderAttemptCorrelations
                    (AttemptId, PartId, ProviderAccount, ExternalId, AcceptedEvidenceId, AcceptedAt)
                VALUES (@attempt, @part, @provider, @external, @evidence, @accepted);
            ELSE IF NOT EXISTS (SELECT 1 FROM integration.ProviderAttemptCorrelations
                WHERE AttemptId = @attempt AND PartId = @part AND ProviderAccount = @provider
                  AND ExternalId = @external AND AcceptedEvidenceId = @evidence AND AcceptedAt = @accepted)
                THROW 51070, 'Conflicting accepted attempt correlation', 1;
            COMMIT;
            """, connection);
        command.Parameters.Add("@attempt", SqlDbType.UniqueIdentifier).Value = attemptId;
        command.Parameters.Add("@part", SqlDbType.BigInt).Value = partId;
        command.Parameters.Add("@provider", SqlDbType.VarChar, 128).Value = providerAccount;
        command.Parameters.Add("@external", SqlDbType.VarChar, 128).Value = externalId;
        command.Parameters.Add("@evidence", SqlDbType.UniqueIdentifier).Value = acceptedEvidenceId;
        command.Parameters.Add("@accepted", SqlDbType.DateTime2).Value = acceptedAt;
        await command.ExecuteNonQueryAsync(token);
    }
}
