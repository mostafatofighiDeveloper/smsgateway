using System.Data;
using Microsoft.Data.SqlClient;
using SmsGateway.Application;

namespace SmsGateway.Infrastructure;

public sealed class SqlPublicationStore(string connectionString) : IPublicationStore
{
    public Task<PublicationEvent?> ReadPendingAsync(Guid eventId, CancellationToken cancellationToken) =>
        ReadAsync(eventId, published: false, cancellationToken);

    internal Task<PublicationEvent?> ReadConfirmedAsync(Guid eventId, CancellationToken cancellationToken) =>
        ReadAsync(eventId, published: true, cancellationToken);

    private async Task<PublicationEvent?> ReadAsync(Guid eventId, bool published, CancellationToken cancellationToken)
    {
        const string sql = """
            SELECT o.EventType, o.SchemaVersion,
                (SELECT o.EventId AS eventId, s.Id AS submissionId, s.CustomerId AS customerId,
                        s.ReceivedAt AS receivedAt, r.Currency AS currency, r.TotalMinor AS totalMinor,
                        r.UnitPriceMinor AS unitPriceMinor, r.PolicyVersionId AS policyVersionId,
                        JSON_QUERY((SELECT m.Id AS messageId, m.Recipient AS recipient,
                            JSON_QUERY((SELECT p.Id AS partId, p.Ordinal AS ordinal, p.Encoding AS encoding,
                                               p.Payload AS payload
                                        FROM messaging.Parts p WHERE p.MessageId = m.Id
                                        ORDER BY p.Ordinal FOR JSON PATH)) AS parts
                            FROM messaging.Messages m WHERE m.SubmissionId = s.Id
                            ORDER BY m.Id FOR JSON PATH)) AS messages
                 FOR JSON PATH, WITHOUT_ARRAY_WRAPPER)
            FROM integration.OutboxEvents o
            JOIN messaging.Submissions s ON s.Id = o.SubmissionId
            JOIN messaging.AdmissionReservations r ON r.SubmissionId = s.Id
            WHERE o.EventId = @EventId AND o.EventType = 'AdmissionRecorded'
                AND ((@Published = 0 AND o.PublishedAt IS NULL) OR (@Published = 1 AND o.PublishedAt IS NOT NULL));
            """;
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);
        await using var command = new SqlCommand(sql, connection);
        command.Parameters.Add("@EventId", SqlDbType.UniqueIdentifier).Value = eventId;
        command.Parameters.Add("@Published", SqlDbType.Bit).Value = published;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken)
            ? new PublicationEvent(eventId, reader.GetString(0), reader.GetInt32(1), reader.GetString(2))
            : null;
    }

    public async Task ConfirmAsync(Guid eventId, JournalPosition position, CancellationToken cancellationToken)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);
        await using var command = new SqlCommand("integration.ConfirmPublication", connection)
        {
            CommandType = CommandType.StoredProcedure
        };
        command.Parameters.Add("@EventId", SqlDbType.UniqueIdentifier).Value = eventId;
        command.Parameters.Add("@StreamIncarnation", SqlDbType.UniqueIdentifier).Value = position.Incarnation;
        command.Parameters.Add("@StreamPartition", SqlDbType.NVarChar, 128).Value = position.Partition;
        command.Parameters.Add("@StreamOffset", SqlDbType.BigInt).Value = position.Offset;
        await command.ExecuteNonQueryAsync(cancellationToken);
    }
}
