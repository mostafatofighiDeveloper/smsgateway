using System.Data;
using Microsoft.Data.SqlClient;

namespace SmsGateway.Infrastructure;

public sealed record SubmissionReportRow(long SubmissionId, long TotalParts, long DeliveredParts, long FailedParts,
    long PendingDeliveryParts, bool PublicationPending);

public sealed class SqlSubmissionReport(string connectionString)
{
    public async Task<SubmissionReportRow?> ReadAsync(long customerId, long submissionId, CancellationToken token)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(customerId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(submissionId);
        await using var db = new SqlConnection(connectionString);
        await db.OpenAsync(token);
        await using var command = new SqlCommand("""
            SELECT s.Id, COUNT_BIG(p.Id),
                SUM(CONVERT(bigint, CASE WHEN d.Outcome = 'Delivered' THEN 1 ELSE 0 END)),
                SUM(CONVERT(bigint, CASE WHEN d.Outcome = 'Failed' THEN 1 ELSE 0 END)),
                SUM(CONVERT(bigint, CASE WHEN p.Id IS NOT NULL AND d.PartId IS NULL THEN 1 ELSE 0 END)),
                CONVERT(bit, CASE WHEN EXISTS (SELECT 1 FROM integration.OutboxEvents o
                    WHERE o.SubmissionId = s.Id AND o.EventType = 'AdmissionRecorded' AND o.PublishedAt IS NULL)
                    THEN 1 ELSE 0 END)
            FROM messaging.Submissions s
            LEFT JOIN messaging.Messages m ON m.SubmissionId = s.Id
            LEFT JOIN messaging.Parts p ON p.MessageId = m.Id
            LEFT JOIN integration.PartDeliveryStates d ON d.PartId = p.Id
            WHERE s.CustomerId = @customer AND s.Id = @submission
            GROUP BY s.Id;
            """, db);
        command.Parameters.Add("@customer", SqlDbType.BigInt).Value = customerId;
        command.Parameters.Add("@submission", SqlDbType.BigInt).Value = submissionId;
        await using var row = await command.ExecuteReaderAsync(token);
        return await row.ReadAsync(token)
            ? new(row.GetInt64(0), row.GetInt64(1), row.GetInt64(2), row.GetInt64(3), row.GetInt64(4), row.GetBoolean(5))
            : null;
    }
}
