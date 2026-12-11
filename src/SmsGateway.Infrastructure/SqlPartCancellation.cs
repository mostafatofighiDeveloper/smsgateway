using System.Data;
using Microsoft.Data.SqlClient;

namespace SmsGateway.Infrastructure;

public enum PartCancellationOutcome : byte { Cancelled, CannotProveUnsent, AlreadyCancelled }

public sealed record PartCancellationResult(PartCancellationOutcome Outcome, bool IsReplay);

public sealed class SqlPartCancellation(string connectionString)
{
    public async Task<PartCancellationResult> CancelAsync(long authorizedCustomer, long partId, Guid operationId,
        CancellationToken token)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(authorizedCustomer);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(partId);
        if (operationId == Guid.Empty) throw new ArgumentException("Operation ID required.", nameof(operationId));
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var command = new SqlCommand("messaging.CancelUnsentPart", connection)
        {
            CommandType = CommandType.StoredProcedure
        };
        command.Parameters.Add("@Operation", SqlDbType.UniqueIdentifier).Value = operationId;
        command.Parameters.Add("@Customer", SqlDbType.BigInt).Value = authorizedCustomer;
        command.Parameters.Add("@Part", SqlDbType.BigInt).Value = partId;
        await using var row = await command.ExecuteReaderAsync(token);
        if (!await row.ReadAsync(token))
            throw new InvalidDataException("Cancellation did not return its outcome.");
        return new((PartCancellationOutcome)row.GetByte(0), row.GetBoolean(1));
    }
}
