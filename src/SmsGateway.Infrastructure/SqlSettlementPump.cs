using System.Data;
using Microsoft.Data.SqlClient;

namespace SmsGateway.Infrastructure;

public sealed class SqlSettlementPump(string connectionString, long? customerScope = null)
{
    public async Task<bool> RunOnceAsync(CancellationToken token)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var pick = new SqlCommand("""
            SELECT TOP (1) j.EvidenceId, a.PartId, s.CustomerId
            FROM customer.SettlementJobs j
            JOIN messaging.SubmitResults r ON r.ResultEventId = j.EvidenceId
            JOIN messaging.SendAttempts a ON a.AttemptId = r.AttemptId
            JOIN messaging.Parts p ON p.Id = a.PartId
            JOIN messaging.Messages m ON m.Id = p.MessageId
            JOIN messaging.Submissions s ON s.Id = m.SubmissionId
            JOIN messaging.AdmissionReservations h ON h.SubmissionId = s.Id
            JOIN customer.AutomaticSettlementPolicies enabled ON enabled.PolicyVersionId = h.PolicyVersionId
            WHERE j.CompletedAt IS NULL AND j.NextAttemptAt <= SYSUTCDATETIME()
                AND (@scope IS NULL OR s.CustomerId = @scope)
            ORDER BY j.NextAttemptAt, j.EvidenceId;
            """, connection);
        Guid evidence;
        pick.Parameters.Add("@scope", SqlDbType.BigInt).Value = (object?)customerScope ?? DBNull.Value;
        long part, customer;
        await using (var row = await pick.ExecuteReaderAsync(token))
        {
            if (!await row.ReadAsync(token)) return false;
            evidence = row.GetGuid(0);
            part = row.GetInt64(1);
            customer = row.GetInt64(2);
        }

        try { await new SqlPartSettlement(connectionString).CaptureAsync(customer, part, evidence, evidence, token, automatic: true); }
        catch (SqlException error) when (error.Number is 51090 or 51091 or 51092)
        {
            // A prior manual capture may have used its own operation ID. The SQL proof below decides completion.
        }

        await using var finish = new SqlCommand("""
            UPDATE customer.SettlementJobs
            SET CompletedAt = CASE WHEN EXISTS (
                    SELECT 1 FROM customer.AdmissionCapturePostings WHERE EvidenceId = @evidence AND PartId = @part
                ) THEN SYSUTCDATETIME() ELSE NULL END,
                NextAttemptAt = DATEADD(second, 30, SYSUTCDATETIME())
            WHERE EvidenceId = @evidence AND CompletedAt IS NULL;
            """, connection);
        finish.Parameters.Add("@evidence", SqlDbType.UniqueIdentifier).Value = evidence;
        finish.Parameters.Add("@part", SqlDbType.BigInt).Value = part;
        await finish.ExecuteNonQueryAsync(token);
        return true;
    }
}
