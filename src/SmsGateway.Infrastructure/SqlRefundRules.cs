using System.Data;
using Microsoft.Data.SqlClient;

namespace SmsGateway.Infrastructure;

public sealed class SqlRefundRules(string connectionString)
{
    public async Task<Guid> PublishAsync(long customer, Guid actor, long version, string provider, string messageType,
        long tariff, string reason, int basisPoints, long maximum, DateTime from, DateTime until, bool synthetic,
        string? evidence, CancellationToken token)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var command = new SqlCommand("""
            INSERT customer.ScopedRefundRules (RuleId, PolicyVersionId, CustomerId, ProviderAccount, MessageType,
                TariffId, ReasonCode, RefundBasisPoints, MaxMinorPerPart, ValidFrom, ValidUntil, IsSynthetic, ContractEvidence, PublishedBy)
            VALUES (@id, @version, @customer, @provider, @type, @tariff, @reason, @basis, @max, @from, @until, @synthetic, @evidence, @actor);
            """, connection);
        var id = Guid.NewGuid();
        command.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = id;
        command.Parameters.Add("@version", SqlDbType.BigInt).Value = version;
        command.Parameters.Add("@customer", SqlDbType.BigInt).Value = customer;
        command.Parameters.Add("@provider", SqlDbType.VarChar, 128).Value = provider;
        command.Parameters.Add("@type", SqlDbType.VarChar, 32).Value = messageType;
        command.Parameters.Add("@tariff", SqlDbType.BigInt).Value = tariff;
        command.Parameters.Add("@reason", SqlDbType.VarChar, 64).Value = reason;
        command.Parameters.Add("@basis", SqlDbType.Int).Value = basisPoints;
        command.Parameters.Add("@max", SqlDbType.BigInt).Value = maximum;
        command.Parameters.Add("@from", SqlDbType.DateTime2).Value = from;
        command.Parameters.Add("@until", SqlDbType.DateTime2).Value = until;
        command.Parameters.Add("@synthetic", SqlDbType.Bit).Value = synthetic;
        command.Parameters.Add("@evidence", SqlDbType.NVarChar, 300).Value = (object?)evidence ?? DBNull.Value;
        command.Parameters.Add("@actor", SqlDbType.UniqueIdentifier).Value = actor;
        await command.ExecuteNonQueryAsync(token);
        return id;
    }

    public async Task<string> ListAsync(long customer, CancellationToken token, bool reviews = false)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var command = new SqlCommand(reviews ? """
            DECLARE @json nvarchar(max) = (
                SELECT TOP (100) v.PartId, v.SourceReceiptId, v.RecordedAt,
                    CASE WHEN EXISTS (SELECT 1 FROM customer.AdmissionCapturePostings c WHERE c.PartId = v.PartId)
                        THEN 'PendingPolicyReview' ELSE 'WaitingForCapture' END AS Status
                FROM customer.RefundReviews v
                JOIN messaging.Parts p ON p.Id = v.PartId
                JOIN messaging.Messages m ON m.Id = p.MessageId
                JOIN messaging.Submissions s ON s.Id = m.SubmissionId
                WHERE s.CustomerId = @customer ORDER BY v.RecordedAt DESC FOR JSON PATH
            );
            SELECT COALESCE(@json, '[]');
            """ : """
            DECLARE @json nvarchar(max) = (
                SELECT TOP (100) RuleId, PolicyVersionId, ProviderAccount, MessageType, TariffId, ReasonCode,
                    RefundBasisPoints, MaxMinorPerPart, ValidFrom, ValidUntil, IsSynthetic, PublishedBy, PublishedAt
                FROM customer.ScopedRefundRules WHERE CustomerId = @customer ORDER BY PublishedAt DESC FOR JSON PATH
            );
            SELECT COALESCE(@json, '[]');
            """, connection);
        command.Parameters.Add("@customer", SqlDbType.BigInt).Value = customer;
        return (string)(await command.ExecuteScalarAsync(token) ?? "[]");
    }
}
