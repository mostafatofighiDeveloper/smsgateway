using System.Data;
using Microsoft.Data.SqlClient;

namespace SmsGateway.Infrastructure;

public sealed class SqlPartRefund(string connectionString)
{
    public async Task RecordDecisionAsync(long authorizedCustomer, long partId, Guid operationId, long amountMinor,
        string authorizedReason, Guid actor, bool approve, CancellationToken token)
    {
        Validate(authorizedCustomer, partId, operationId, amountMinor, authorizedReason);
        if (actor == Guid.Empty) throw new ArgumentException("Refund actor required.", nameof(actor));
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var command = new SqlCommand("messaging.RecordRefundDecision", connection) { CommandType = CommandType.StoredProcedure };
        AddParameters(command, authorizedCustomer, partId, operationId, amountMinor, authorizedReason);
        command.Parameters.Add("@Actor", SqlDbType.UniqueIdentifier).Value = actor;
        command.Parameters.Add("@Approve", SqlDbType.Bit).Value = approve;
        await command.ExecuteNonQueryAsync(token);
    }

    public async Task<bool> RefundAsync(long authorizedCustomer, long partId, Guid operationId, long amountMinor,
        string authorizedReason, CancellationToken token)
    {
        Validate(authorizedCustomer, partId, operationId, amountMinor, authorizedReason);
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var command = new SqlCommand("messaging.RefundCapturedPart", connection) { CommandType = CommandType.StoredProcedure };
        AddParameters(command, authorizedCustomer, partId, operationId, amountMinor, authorizedReason);
        return await command.ExecuteScalarAsync(token) is bool posted
            ? posted : throw new InvalidDataException("Refund did not return an outcome.");
    }

    private static void Validate(long authorizedCustomer, long partId, Guid operationId, long amountMinor, string authorizedReason)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(authorizedCustomer);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(partId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(amountMinor);
        if (operationId == Guid.Empty) throw new ArgumentException("Refund operation ID required.", nameof(operationId));
        if (string.IsNullOrEmpty(authorizedReason) || authorizedReason.Length > 64
            || authorizedReason.Any(c => c is < '!' or > '~'))
            throw new ArgumentException("A valid authorized refund reason is required.", nameof(authorizedReason));
    }

    private static void AddParameters(SqlCommand command, long authorizedCustomer, long partId, Guid operationId,
        long amountMinor, string authorizedReason)
    {
        command.Parameters.Add("@Customer", SqlDbType.BigInt).Value = authorizedCustomer;
        command.Parameters.Add("@Part", SqlDbType.BigInt).Value = partId;
        command.Parameters.Add("@Operation", SqlDbType.UniqueIdentifier).Value = operationId;
        command.Parameters.Add("@Amount", SqlDbType.BigInt).Value = amountMinor;
        command.Parameters.Add("@Reason", SqlDbType.VarChar, 64).Value = authorizedReason;
    }
}
