using System.Data;
using Microsoft.Data.SqlClient;
using SmsGateway.Domain;

namespace SmsGateway.Infrastructure;

public sealed class SqlProviderFailover(string connectionString)
{
    public async Task<bool> DecideAsync(SendAttempt target, int attemptNo, string provider, Guid priorEvidence,
        Guid owner, CancellationToken token)
    {
        if (attemptNo < 2 || priorEvidence == Guid.Empty || owner == Guid.Empty)
            throw new ArgumentException("Failover requires a prior result, a later attempt and a dispatch owner.");
        if (string.IsNullOrEmpty(provider) || provider.Length > 128 || provider.Any(c => c is < '!' or > '~'))
            throw new ArgumentException("Invalid target provider.", nameof(provider));
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var command = new SqlCommand("messaging.RecordProviderFailover", connection) { CommandType = CommandType.StoredProcedure };
        command.Parameters.Add("@Attempt", SqlDbType.UniqueIdentifier).Value = target.Id;
        command.Parameters.Add("@Part", SqlDbType.BigInt).Value = target.PartId;
        command.Parameters.Add("@Number", SqlDbType.Int).Value = attemptNo;
        command.Parameters.Add("@Provider", SqlDbType.VarChar, 128).Value = provider;
        command.Parameters.Add("@ProviderId", SqlDbType.BigInt).Value = target.ProviderAccountId;
        command.Parameters.Add("@Evidence", SqlDbType.UniqueIdentifier).Value = priorEvidence;
        command.Parameters.Add("@Owner", SqlDbType.UniqueIdentifier).Value = owner;
        command.Parameters.Add("@Epoch", SqlDbType.BigInt).Value = target.Epoch;
        return await command.ExecuteScalarAsync(token) is bool changed
            ? changed : throw new InvalidDataException("Failover did not return a decision.");
    }
}
