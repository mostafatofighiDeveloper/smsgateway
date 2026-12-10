using System.Data;
using Microsoft.Data.SqlClient;

namespace SmsGateway.Infrastructure;

public sealed class SqlAdmission(string connectionString)
{
    public async Task<AdmissionResult> AdmitAsync(long customerId, string scope, string key, byte[] hash,
        string recipient, string parts, string currency, long unitPrice, long policyVersion,
        CancellationToken cancellationToken)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);
        await using var command = new SqlCommand("messaging.Admit", connection)
        {
            CommandType = CommandType.StoredProcedure
        };
        command.Parameters.Add("@CustomerId", SqlDbType.BigInt).Value = customerId;
        command.Parameters.Add("@ClientScope", SqlDbType.NVarChar, 128).Value = scope;
        command.Parameters.Add("@Key", SqlDbType.NVarChar, 128).Value = key;
        command.Parameters.Add("@RequestHash", SqlDbType.VarBinary, 32).Value = hash;
        command.Parameters.Add("@Recipient", SqlDbType.VarChar, 20).Value = recipient;
        command.Parameters.Add("@Parts", SqlDbType.NVarChar, -1).Value = parts;
        command.Parameters.Add("@Currency", SqlDbType.Char, 3).Value = currency;
        command.Parameters.Add("@UnitPriceMinor", SqlDbType.BigInt).Value = unitPrice;
        command.Parameters.Add("@PolicyVersionId", SqlDbType.BigInt).Value = policyVersion;
        command.Parameters.Add("@ExpiresAt", SqlDbType.DateTime2).Value = DateTime.UtcNow.AddDays(7);
        try
        {
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
                throw new InvalidOperationException("Admission returned no result.");
            return new(reader.GetInt64(0), reader.GetBoolean(1), null);
        }
        catch (SqlException error) when (error.Number is 51002 or 51004 or 51058)
        {
            return new(null, false, error.Number switch
            {
                51002 => "idempotency_conflict",
                51004 => "credit_unavailable",
                _ => "publication_route_unavailable"
            });
        }
    }
}

public sealed record AdmissionResult(long? SubmissionId, bool IsReplay, string? ErrorCode);
