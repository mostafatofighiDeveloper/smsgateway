using System.Data;
using Microsoft.Data.SqlClient;

namespace SmsGateway.Infrastructure;

public sealed class SqlPartSettlement(string connectionString)
{
    public async Task<bool> CaptureAsync(long authorizedCustomer, long partId, Guid operationId, Guid evidenceId,
        CancellationToken token, bool automatic = false)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(authorizedCustomer);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(partId);
        if (operationId == Guid.Empty || evidenceId == Guid.Empty)
            throw new ArgumentException("Capture operation and evidence IDs are required.");
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var command = new SqlCommand("messaging.CaptureAcceptedPart", connection)
        {
            CommandType = CommandType.StoredProcedure
        };
        command.Parameters.Add("@Customer", SqlDbType.BigInt).Value = authorizedCustomer;
        command.Parameters.Add("@Part", SqlDbType.BigInt).Value = partId;
        command.Parameters.Add("@Operation", SqlDbType.UniqueIdentifier).Value = operationId;
        command.Parameters.Add("@Evidence", SqlDbType.UniqueIdentifier).Value = evidenceId;
        command.Parameters.Add("@Automatic", SqlDbType.Bit).Value = automatic;
        return await command.ExecuteScalarAsync(token) is bool posted
            ? posted : throw new InvalidDataException("Capture did not return an outcome.");
    }
}
