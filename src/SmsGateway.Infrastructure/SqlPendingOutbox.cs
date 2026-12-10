using Microsoft.Data.SqlClient;
using SmsGateway.Application;

namespace SmsGateway.Infrastructure;

public sealed class SqlPendingOutbox(string connectionString, string producerName) : IPendingOutbox
{
    public async Task<IReadOnlyList<Guid>> ReadPendingIdsAsync(int limit, CancellationToken cancellationToken)
    {
        if (limit is < 1 or > 1000) throw new ArgumentOutOfRangeException(nameof(limit));
        const string sql = """
            SELECT TOP (@Limit) o.EventId
            FROM integration.StreamRelayAssignments a
            JOIN integration.OutboxEvents o ON o.EventId = a.EventId
            LEFT JOIN integration.StreamPublishingIds p ON p.EventId = o.EventId
            WHERE a.ProducerName = @Producer AND o.PublishedAt IS NULL AND o.EventType = 'AdmissionRecorded'
              AND (p.ProducerName IS NULL OR p.ProducerName = a.ProducerName)
            ORDER BY CASE WHEN p.PublishingId IS NULL THEN 1 ELSE 0 END, p.PublishingId, o.CreatedAt, o.EventId;
            """;
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);
        await using var command = new SqlCommand(sql, connection);
        command.Parameters.Add("@Limit", System.Data.SqlDbType.Int).Value = limit;
        command.Parameters.Add("@Producer", System.Data.SqlDbType.NVarChar, 128).Value = producerName;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var ids = new List<Guid>();
        while (await reader.ReadAsync(cancellationToken)) ids.Add(reader.GetGuid(0));
        return ids;
    }
}
