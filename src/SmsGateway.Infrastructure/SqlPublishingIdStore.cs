using System.Data;
using Microsoft.Data.SqlClient;

namespace SmsGateway.Infrastructure;

public sealed class SqlPublishingIdStore(string connectionString)
{
    public async Task<ProducerSessionLock> AcquireProducerAsync(string producerName, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(producerName) || producerName.Length > 128 || producerName != producerName.Trim())
            throw new ArgumentException("Valid producer name required.", nameof(producerName));

        var connection = new SqlConnection(connectionString);
        try
        {
            await connection.OpenAsync(cancellationToken);
            await using var command = new SqlCommand("""
                DECLARE @result int;
                EXEC @result = sys.sp_getapplock @Resource = @Resource,
                    @LockMode = 'Exclusive', @LockOwner = 'Session', @LockTimeout = 0;
                SELECT @result;
                """, connection);
            command.Parameters.Add("@Resource", SqlDbType.NVarChar, 255).Value = "tx02-producer:" + producerName;
            var result = (int)(await command.ExecuteScalarAsync(cancellationToken))!;
            if (result < 0) throw new InvalidOperationException("Producer is already owned by another session.");
            return new ProducerSessionLock(connection, producerName);
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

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
        // Retry only SQL deadlock victims before publishing, with the same event ID.
        object? result;
        for (var retry = 0; ; retry++)
        {
            try
            {
                result = await command.ExecuteScalarAsync(cancellationToken);
                break;
            }
            catch (SqlException ex) when (ex.Number == 1205 && retry < 3 && System.Transactions.Transaction.Current is null)
            {
                await Task.Delay(Random.Shared.Next(40, 100) << retry, cancellationToken);
            }
        }
        return result is long publishingId && publishingId > 0
            ? publishingId
            : throw new InvalidOperationException("Publishing ID allocation returned no valid result.");
    }
}

public sealed class ProducerSessionLock : IAsyncDisposable
{
    private readonly SqlConnection connection;
    private readonly string producerName;

    internal ProducerSessionLock(SqlConnection connection, string producerName)
    {
        this.connection = connection;
        this.producerName = producerName;
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            if (connection.State == ConnectionState.Open)
            {
                await using var command = new SqlCommand("""
                    EXEC sys.sp_releaseapplock @Resource = @Resource, @LockOwner = 'Session';
                    """, connection);
                command.Parameters.Add("@Resource", SqlDbType.NVarChar, 255).Value = "tx02-producer:" + producerName;
                await command.ExecuteNonQueryAsync();
            }
        }
        finally { await connection.DisposeAsync(); }
    }
}
