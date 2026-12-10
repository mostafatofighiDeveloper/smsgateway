using Microsoft.Data.SqlClient;
using SmsGateway.Application;

namespace SmsGateway.Infrastructure;

public sealed class SqlPendingOutbox(string connectionString) : IPendingOutbox
{
    public async Task<IReadOnlyList<Guid>> ReadPendingIdsAsync(int limit, CancellationToken cancellationToken)
    {
        if (limit is < 1 or > 1000) throw new ArgumentOutOfRangeException(nameof(limit));
        const string sql = "SELECT TOP (@Limit) EventId FROM integration.OutboxEvents WHERE PublishedAt IS NULL AND EventType = 'AdmissionRecorded' ORDER BY CreatedAt, EventId";
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);
        await using var command = new SqlCommand(sql, connection);
        command.Parameters.Add("@Limit", System.Data.SqlDbType.Int).Value = limit;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var ids = new List<Guid>();
        while (await reader.ReadAsync(cancellationToken)) ids.Add(reader.GetGuid(0));
        return ids;
    }
}
