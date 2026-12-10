using System.Data;
using Microsoft.Data.SqlClient;

namespace SmsGateway.Infrastructure;

public sealed class SqlPublishingIdStore(string connectionString)
{
    public async Task<long> GetOrAllocateAsync(Guid eventId, string producerName, string streamName,
        CancellationToken cancellationToken)
    {
        if (eventId == Guid.Empty) throw new ArgumentException("Event ID required.", nameof(eventId));
        if (string.IsNullOrWhiteSpace(producerName) || producerName.Length > 128 || producerName != producerName.Trim())
            throw new ArgumentException("Valid producer name required.", nameof(producerName));
        if (string.IsNullOrWhiteSpace(streamName) || streamName.Length > 128 || streamName != streamName.Trim())
            throw new ArgumentException("Valid stream name required.", nameof(streamName));

        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);
        await using var command = new SqlCommand("integration.AllocatePublishingId", connection)
        {
            CommandType = CommandType.StoredProcedure
        };
        command.Parameters.Add("@EventId", SqlDbType.UniqueIdentifier).Value = eventId;
        command.Parameters.Add("@ProducerName", SqlDbType.NVarChar, 128).Value = producerName;
        command.Parameters.Add("@StreamName", SqlDbType.NVarChar, 128).Value = streamName;
        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result is long publishingId && publishingId > 0
            ? publishingId
            : throw new InvalidOperationException("Publishing ID allocation returned no valid result.");
    }
}
