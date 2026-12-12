using System.Data;
using System.Text;
using System.Text.Json;
using Microsoft.Data.SqlClient;

namespace SmsGateway.Infrastructure;

public sealed class SqlTestLabMessageTrace(string connection)
{
    public async Task<JsonElement?> ReadAsync(long customer, long submission, CancellationToken token)
    {
        await using var db = new SqlConnection(connection);
        await db.OpenAsync(token);
        await using var query = new SqlCommand("""
            SELECT s.Id AS submissionId, s.ReceivedAt AS admittedAtUtc, r.Currency AS currency,
                r.TotalMinor AS reservedMinor, o.EventId AS eventId, o.PublishedAt AS publishedAtUtc,
                JSON_QUERY((
                    SELECT p.Id AS partId, p.Ordinal AS ordinal, m.Id AS messageId, d.Outcome AS delivery,
                        d.LastReceiptId AS receiptId, d.UpdatedAt AS deliveryAtUtc,
                        JSON_QUERY((
                            SELECT TOP (32) a.AttemptId AS attemptId, a.ProviderAccount AS provider,
                                a.IntentRecordedAt AS intentAtUtc, a.State AS attemptState,
                                result.ResultEventId AS resultEventId, result.Outcome AS submitOutcome,
                                result.ProviderMessageId AS providerMessageId, result.RecordedAt AS submittedAtUtc
                            FROM messaging.SendAttempts a
                            LEFT JOIN messaging.SubmitResults result ON result.AttemptId = a.AttemptId
                            WHERE a.PartId = p.Id ORDER BY a.AttemptNo DESC FOR JSON PATH
                        )) AS attempts,
                        c.OperationId AS captureId, c.AmountMinor AS capturedMinor, c.RecordedAt AS capturedAtUtc,
                        JSON_QUERY((SELECT TOP (32) f.OperationId AS operationId, f.AmountMinor AS amountMinor,
                            f.RecordedAt AS recordedAtUtc FROM customer.AdmissionRefundPostings f
                            WHERE f.CaptureOperationId = c.OperationId ORDER BY f.RecordedAt DESC FOR JSON PATH)) AS refunds,
                        JSON_QUERY((SELECT TOP (32) rel.OperationId AS operationId, rel.AmountMinor AS amountMinor,
                            rel.RecordedAt AS recordedAtUtc FROM customer.AdmissionReleasePostings rel
                            WHERE rel.PartId = p.Id ORDER BY rel.RecordedAt DESC FOR JSON PATH)) AS releases
                    FROM messaging.Messages m JOIN messaging.Parts p ON p.MessageId = m.Id
                    LEFT JOIN integration.PartDeliveryStates d ON d.PartId = p.Id
                    LEFT JOIN customer.AdmissionCapturePostings c ON c.PartId = p.Id
                    WHERE m.SubmissionId = s.Id ORDER BY p.Ordinal FOR JSON PATH
                )) AS parts
            FROM messaging.Submissions s
            JOIN messaging.AdmissionReservations r ON r.SubmissionId = s.Id
            LEFT JOIN integration.OutboxEvents o ON o.SubmissionId = s.Id AND o.EventType = 'AdmissionRecorded'
            WHERE s.Id = @id AND s.CustomerId = @customer AND EXISTS (
                SELECT 1 FROM messaging.IdempotencyClaims k WHERE k.CustomerId = @customer
                    AND k.SubmissionId = s.Id AND k.ClientScope = 'test-lab' AND k.[Key] LIKE 'lab-%')
            FOR JSON PATH, WITHOUT_ARRAY_WRAPPER;
            """, db) { CommandTimeout = 5 };
        query.Parameters.Add("@customer", SqlDbType.BigInt).Value = customer;
        query.Parameters.Add("@id", SqlDbType.BigInt).Value = submission;
        await using var rows = await query.ExecuteReaderAsync(token);
        var buffer = new StringBuilder();
        while (await rows.ReadAsync(token))
        {
            if (!rows.IsDBNull(0)) buffer.Append(rows.GetString(0));
            if (buffer.Length > 256_000) throw new InvalidDataException("Test Lab trace exceeds its size limit.");
        }
        if (buffer.Length == 0) return null;
        using var document = JsonDocument.Parse(buffer.ToString());
        return document.RootElement.Clone();
    }
}
