using System.Data;
using Microsoft.Data.SqlClient;

namespace SmsGateway.Infrastructure;

public sealed record SmppTestChannelRecord(Guid ChannelId, int Version, string Name, string Host, int Port,
    string SystemId, string ProtectedPassword, int Tps, bool IsEnabled, DateTime RecordedAtUtc, string ChangedBy);

public sealed class SmppTestChannelNotFoundException() : Exception("SMPP Test Lab channel was not found.");
public sealed class SmppTestChannelVersionConflictException(int currentVersion)
    : Exception("SMPP Test Lab channel version conflict.")
{
    public int CurrentVersion { get; } = currentVersion;
}

public sealed class SqlSmppTestChannelStore(string connectionString)
{
    private const string Columns = "ChannelId,Version,Name,Host,Port,SystemId,ProtectedPassword,Tps,IsEnabled,RecordedAtUtc,ChangedBy";

    public async Task<IReadOnlyList<SmppTestChannelRecord>> ListAsync(CancellationToken token)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var command = new SqlCommand($"SELECT {Columns} FROM operations.SmppTestChannelVersions WHERE IsCurrent=1 ORDER BY Name,ChannelId", connection);
        await using var reader = await command.ExecuteReaderAsync(token);
        var records = new List<SmppTestChannelRecord>();
        while (await reader.ReadAsync(token)) records.Add(Read(reader));
        return records;
    }

    public async Task<SmppTestChannelRecord?> GetAsync(Guid channelId, CancellationToken token)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var command = new SqlCommand($"SELECT {Columns} FROM operations.SmppTestChannelVersions WHERE ChannelId=@id AND IsCurrent=1", connection);
        command.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = channelId;
        await using var reader = await command.ExecuteReaderAsync(token);
        return await reader.ReadAsync(token) ? Read(reader) : null;
    }

    public async Task<SmppTestChannelRecord> CreateAsync(Guid id, string name, string host, int port,
        string systemId, string protectedPassword, int tps, string actor, CancellationToken token)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.Serializable, token);
        var record = new SmppTestChannelRecord(id, 1, name, host, port, systemId, protectedPassword, tps,
            true, DateTime.UtcNow, actor);
        await InsertAsync(connection, (SqlTransaction)transaction, record, token);
        await transaction.CommitAsync(token);
        return record;
    }

    public async Task<SmppTestChannelRecord> UpdateAsync(Guid id, int expectedVersion, string name, string host,
        int port, string systemId, string? protectedPassword, int tps, bool enabled, string actor, CancellationToken token)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.Serializable, token);
        var current = await FindCurrentAsync(connection, (SqlTransaction)transaction, id, token)
            ?? throw new SmppTestChannelNotFoundException();
        if (current.Version != expectedVersion) throw new SmppTestChannelVersionConflictException(current.Version);
        var updated = current with
        {
            Version = checked(current.Version + 1), Name = name, Host = host, Port = port, SystemId = systemId,
            ProtectedPassword = protectedPassword ?? current.ProtectedPassword, Tps = tps, IsEnabled = enabled,
            RecordedAtUtc = DateTime.UtcNow, ChangedBy = actor
        };
        await RetireCurrentAsync(connection, (SqlTransaction)transaction, current, token);
        await InsertAsync(connection, (SqlTransaction)transaction, updated, token);
        await transaction.CommitAsync(token);
        return updated;
    }

    public async Task<SmppTestChannelRecord> CloneAsync(Guid sourceId, int expectedVersion, Guid cloneId,
        string cloneName, string actor, CancellationToken token)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.Serializable, token);
        var source = await FindCurrentAsync(connection, (SqlTransaction)transaction, sourceId, token)
            ?? throw new SmppTestChannelNotFoundException();
        if (source.Version != expectedVersion) throw new SmppTestChannelVersionConflictException(source.Version);
        var clone = source with { ChannelId = cloneId, Version = 1, Name = cloneName, IsEnabled = false,
            RecordedAtUtc = DateTime.UtcNow, ChangedBy = actor };
        await InsertAsync(connection, (SqlTransaction)transaction, clone, token);
        await transaction.CommitAsync(token);
        return clone;
    }

    private static async Task<SmppTestChannelRecord?> FindCurrentAsync(SqlConnection connection,
        SqlTransaction transaction, Guid id, CancellationToken token)
    {
        await using var command = new SqlCommand($"SELECT {Columns} FROM operations.SmppTestChannelVersions WITH (UPDLOCK,HOLDLOCK) WHERE ChannelId=@id AND IsCurrent=1", connection, transaction);
        command.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = id;
        await using var reader = await command.ExecuteReaderAsync(token);
        return await reader.ReadAsync(token) ? Read(reader) : null;
    }

    private static async Task RetireCurrentAsync(SqlConnection connection, SqlTransaction transaction,
        SmppTestChannelRecord current, CancellationToken token)
    {
        await using var command = new SqlCommand("UPDATE operations.SmppTestChannelVersions SET IsCurrent=0 WHERE ChannelId=@id AND Version=@version AND IsCurrent=1", connection, transaction);
        command.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = current.ChannelId;
        command.Parameters.Add("@version", SqlDbType.Int).Value = current.Version;
        if (await command.ExecuteNonQueryAsync(token) != 1) throw new SmppTestChannelVersionConflictException(current.Version);
    }

    private static async Task InsertAsync(SqlConnection connection, SqlTransaction transaction,
        SmppTestChannelRecord record, CancellationToken token)
    {
        await using var command = new SqlCommand("""
            INSERT operations.SmppTestChannelVersions
                (ChannelId,Version,Name,Host,Port,SystemId,ProtectedPassword,Tps,IsEnabled,IsCurrent,RecordedAtUtc,ChangedBy)
            VALUES (@id,@version,@name,@host,@port,@systemId,@password,@tps,@enabled,1,@recorded,@actor);
            """, connection, transaction);
        command.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = record.ChannelId;
        command.Parameters.Add("@version", SqlDbType.Int).Value = record.Version;
        command.Parameters.Add("@name", SqlDbType.NVarChar, 64).Value = record.Name;
        command.Parameters.Add("@host", SqlDbType.VarChar, 45).Value = record.Host;
        command.Parameters.Add("@port", SqlDbType.Int).Value = record.Port;
        command.Parameters.Add("@systemId", SqlDbType.VarChar, 64).Value = record.SystemId;
        command.Parameters.Add("@password", SqlDbType.NVarChar, 2048).Value = record.ProtectedPassword;
        command.Parameters.Add("@tps", SqlDbType.Int).Value = record.Tps;
        command.Parameters.Add("@enabled", SqlDbType.Bit).Value = record.IsEnabled;
        command.Parameters.Add("@recorded", SqlDbType.DateTime2).Value = record.RecordedAtUtc;
        command.Parameters.Add("@actor", SqlDbType.VarChar, 128).Value = record.ChangedBy;
        await command.ExecuteNonQueryAsync(token);
    }

    private static SmppTestChannelRecord Read(SqlDataReader reader) => new(
        reader.GetGuid(0), reader.GetInt32(1), reader.GetString(2), reader.GetString(3), reader.GetInt32(4),
        reader.GetString(5), reader.GetString(6), reader.GetInt32(7), reader.GetBoolean(8),
        DateTime.SpecifyKind(reader.GetDateTime(9), DateTimeKind.Utc), reader.GetString(10));
}
