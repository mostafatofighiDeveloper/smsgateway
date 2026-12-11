using System.Data;
using Microsoft.Data.SqlClient;

namespace SmsGateway.Infrastructure;

public enum PublisherHandoffState
{
    Started,
    Pending,
    Completed
}

public sealed record PublisherHandoff(Guid ScopeId, string VirtualHost, string Stream, PublisherHandoffState State);
public sealed record ActiveStreamPublisher(Guid ScopeId, string VirtualHost, string Stream, Guid Incarnation, long Generation)
{
    internal long? CutoverBarrierOffset { get; init; }
}

public sealed class SqlStreamPublisherAuthorityStore(string connectionString)
{
    public async Task<ActiveStreamPublisher?> ReadActiveStreamAsync(string producerName, CancellationToken token)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var command = new SqlCommand("""
            SELECT authority.ScopeId, authority.VirtualHost, authority.StreamName, stream.Incarnation, authority.Generation,
                cutover.ConfirmedOffset + 1
            FROM integration.StreamPublisherAuthorities AS authority WITH (HOLDLOCK)
            JOIN integration.StreamIncarnations AS stream WITH (HOLDLOCK) ON stream.ProducerName = authority.ProducerName
            LEFT JOIN integration.StorageCutoverPublisherGrants AS cutover WITH (HOLDLOCK)
                ON cutover.DestinationIncarnation = stream.Incarnation AND cutover.PublishingEnabledAt IS NOT NULL
            WHERE authority.ProducerName = @ProducerName
              AND NOT EXISTS (
                  SELECT 1 FROM integration.StreamPublisherHandoffs AS handoff WITH (HOLDLOCK)
                  WHERE handoff.ProducerName = authority.ProducerName AND handoff.CompletedAt IS NULL
              );
            """, connection);
        AddProducer(command, producerName);
        await using var row = await command.ExecuteReaderAsync(token);
        return await row.ReadAsync(token)
            ? new ActiveStreamPublisher(row.GetGuid(0), row.GetString(1), row.GetString(2), row.GetGuid(3), row.GetInt64(4))
              { CutoverBarrierOffset = row.IsDBNull(5) ? null : row.GetInt64(5) }
            : null;
    }

    public async Task RegisterIncarnationAsync(string producerName, Guid incarnation, CancellationToken token)
    {
        ArgumentOutOfRangeException.ThrowIfEqual(incarnation, Guid.Empty);
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var command = new SqlCommand("""
            INSERT integration.StreamIncarnations (ProducerName, Incarnation)
            VALUES (@ProducerName, @Incarnation);
            """, connection);
        AddProducer(command, producerName);
        command.Parameters.Add("@Incarnation", SqlDbType.UniqueIdentifier).Value = incarnation;
        await command.ExecuteNonQueryAsync(token);
    }
    public async Task<long?> ReadActiveGenerationAsync(string producerName, CancellationToken cancellationToken)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);
        await using var command = new SqlCommand("""
            SELECT authority.Generation
            FROM integration.StreamPublisherAuthorities AS authority WITH (HOLDLOCK)
            WHERE authority.ProducerName = @ProducerName
              AND NOT EXISTS (
                  SELECT 1 FROM integration.StreamPublisherHandoffs AS handoff WITH (HOLDLOCK)
                  WHERE handoff.ProducerName = authority.ProducerName AND handoff.CompletedAt IS NULL
              );
            """, connection);
        AddProducer(command, producerName);
        return (long?)await command.ExecuteScalarAsync(cancellationToken);
    }

    public async Task<PublisherHandoff> BeginAsync(string producerName, long expectedGeneration, Guid operationId,
        CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(expectedGeneration);
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);
        await using var command = CreateHandoffCommand("integration.BeginStreamPublisherHandoff", connection,
            producerName, operationId);
        command.Parameters.Add("@FromGeneration", SqlDbType.BigInt).Value = expectedGeneration;
        await using var result = await command.ExecuteReaderAsync(cancellationToken);
        if (!await result.ReadAsync(cancellationToken))
            throw new InvalidOperationException("SQL returned no publisher handoff.");

        return ReadHandoff(result);
    }

    internal async Task<PublisherHandoff> ReadAsync(string producerName, long expectedGeneration, Guid operationId,
        CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfEqual(operationId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(expectedGeneration);
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);
        await using var command = new SqlCommand("""
            SELECT authority.ScopeId, authority.VirtualHost, authority.StreamName,
                CASE WHEN handoff.CompletedAt IS NULL THEN 1 ELSE 2 END
            FROM integration.StreamPublisherHandoffs AS handoff
            JOIN integration.StreamPublisherAuthorities AS authority ON authority.ProducerName = handoff.ProducerName
            WHERE handoff.ProducerName = @ProducerName AND handoff.OperationId = @OperationId
              AND handoff.FromGeneration = @FromGeneration;
            """, connection);
        AddProducer(command, producerName);
        command.Parameters.Add("@OperationId", SqlDbType.UniqueIdentifier).Value = operationId;
        command.Parameters.Add("@FromGeneration", SqlDbType.BigInt).Value = expectedGeneration;
        await using var result = await command.ExecuteReaderAsync(cancellationToken);
        if (!await result.ReadAsync(cancellationToken))
            throw new InvalidOperationException("No matching publisher handoff exists.");
        return ReadHandoff(result);
    }

    private static PublisherHandoff ReadHandoff(SqlDataReader result)
    {
        var state = result.GetInt32(3) switch
        {
            0 => PublisherHandoffState.Started,
            1 => PublisherHandoffState.Pending,
            2 => PublisherHandoffState.Completed,
            _ => throw new InvalidOperationException("SQL returned an unknown publisher handoff state.")
        };
        return new PublisherHandoff(result.GetGuid(0), result.GetString(1), result.GetString(2), state);
    }

    internal async Task CompleteAsync(string producerName, Guid operationId, string brokerNode,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(brokerNode);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(brokerNode.Length, 256);
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);
        await using var command = CreateHandoffCommand("integration.CompleteStreamPublisherHandoff", connection,
            producerName, operationId);
        command.Parameters.Add("@BrokerNode", SqlDbType.NVarChar, 256).Value = brokerNode;
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private static SqlCommand CreateHandoffCommand(string procedure, SqlConnection connection, string producerName,
        Guid operationId)
    {
        ArgumentOutOfRangeException.ThrowIfEqual(operationId, Guid.Empty);
        ValidateProducer(producerName);
        var command = new SqlCommand(procedure, connection) { CommandType = CommandType.StoredProcedure };
        command.Parameters.Add("@ProducerName", SqlDbType.NVarChar, 128).Value = producerName;
        command.Parameters.Add("@OperationId", SqlDbType.UniqueIdentifier).Value = operationId;
        return command;
    }

    private static void AddProducer(SqlCommand command, string producerName)
    {
        ValidateProducer(producerName);
        command.Parameters.Add("@ProducerName", SqlDbType.NVarChar, 128).Value = producerName;
    }

    private static void ValidateProducer(string producerName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(producerName);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(producerName.Length, 128);
        if (producerName != producerName.Trim())
            throw new ArgumentException("Producer name must be trimmed.", nameof(producerName));
    }
}
