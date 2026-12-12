using System.Data;
using Microsoft.Data.SqlClient;
using SmsGateway.Application;

namespace SmsGateway.Infrastructure;

public sealed class SqlTestLabSimulatorStore(string connectionString)
{
    private const string Columns = "SimulatorId, Version, Name, Protocol, Endpoint, Tps, MaxPending, ResponseDelayMs, " +
        "SubmitFailurePercent, DeliverySuccessPercent, MinDeliveryDelayMs, MaxDeliveryDelayMs, DesiredState, RecordedAtUtc";
    private const string CurrentSelect = "SELECT " + Columns + " FROM operations.TestLabSimulatorVersions WITH (UPDLOCK,HOLDLOCK) WHERE SimulatorId=@id AND IsCurrent=1";

    public async Task<IReadOnlyList<SimulatorConfigurationVersion>> ListAsync(CancellationToken token)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var command = new SqlCommand("SELECT TOP (128) " + Columns + " FROM operations.TestLabSimulatorVersions WHERE IsCurrent=1 ORDER BY Name", connection)
            { CommandTimeout = 3 };
        await using var reader = await command.ExecuteReaderAsync(token);
        var result = new List<SimulatorConfigurationVersion>();
        while (await reader.ReadAsync(token)) result.Add(Read(reader));
        return result;
    }

    public async Task<SimulatorConfigurationVersion> CreateAsync(Guid id, SimulatorConfigurationInput input, string actor, CancellationToken token)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.Serializable, token);
        await EnsureCapacityAsync(connection, (SqlTransaction)transaction, token);
        var created = await InsertAsync(connection, (SqlTransaction)transaction, id, 1, input, "Stopped", actor, token);
        await transaction.CommitAsync(token);
        return created;
    }

    public async Task<SimulatorConfigurationVersion> UpdateAsync(Guid id, int expectedVersion, SimulatorConfigurationInput input,
        string actor, CancellationToken token)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(IsolationLevel.Serializable, token);
        var current = await ReadCurrentAsync(connection, transaction, id, token);
        VerifyVersion(current, expectedVersion);
        if (!string.Equals(current.Endpoint, input.Endpoint, StringComparison.OrdinalIgnoreCase))
            throw new SimulatorConfigurationStateConflictException("Endpoint is immutable; clone the simulator to move it.");
        await RetireCurrentAsync(connection, transaction, id, expectedVersion, token);
        var updated = await InsertAsync(connection, transaction, id, checked(expectedVersion + 1), input, current.DesiredState, actor, token);
        await transaction.CommitAsync(token);
        return updated;
    }

    public async Task<SimulatorConfigurationVersion> CloneAsync(Guid sourceId, int expectedVersion, string newName, string newEndpoint,
        string actor, CancellationToken token)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(IsolationLevel.Serializable, token);
        var source = await ReadCurrentAsync(connection, transaction, sourceId, token);
        VerifyVersion(source, expectedVersion);
        await EnsureCapacityAsync(connection, transaction, token);
        var input = new SimulatorConfigurationInput(newName, source.Protocol, newEndpoint, source.Tps, source.MaxPending,
            source.ResponseDelayMs, source.SubmitFailurePercent, source.DeliverySuccessPercent,
            source.MinDeliveryDelayMs, source.MaxDeliveryDelayMs);
        var clone = await InsertAsync(connection, transaction, Guid.NewGuid(), 1, input, "Stopped", actor, token);
        await transaction.CommitAsync(token);
        return clone;
    }

    public async Task<SimulatorConfigurationVersion> ChangeStateAsync(Guid id, int expectedVersion, string action,
        string actor, CancellationToken token)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(token);
        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(IsolationLevel.Serializable, token);
        var current = await ReadCurrentAsync(connection, transaction, id, token);
        VerifyVersion(current, expectedVersion);
        var desired = action switch
        {
            "start" when current.DesiredState == "Disabled" => throw new SimulatorConfigurationStateConflictException("Disabled simulator cannot be started."),
            "start" => "Running",
            "enable" when current.DesiredState == "Disabled" => "Stopped",
            "enable" => current.DesiredState,
            "stop" when current.DesiredState == "Disabled" => current.DesiredState,
            "stop" => "Stopped",
            "drain" => current.DesiredState == "Running" ? "Draining" : current.DesiredState,
            "disable" => "Disabled",
            _ => throw new ArgumentOutOfRangeException(nameof(action))
        };
        if (desired == current.DesiredState)
        {
            await transaction.CommitAsync(token);
            return current;
        }
        await RetireCurrentAsync(connection, transaction, id, expectedVersion, token);
        var input = new SimulatorConfigurationInput(current.Name, current.Protocol, current.Endpoint, current.Tps, current.MaxPending,
            current.ResponseDelayMs, current.SubmitFailurePercent, current.DeliverySuccessPercent,
            current.MinDeliveryDelayMs, current.MaxDeliveryDelayMs);
        var changed = await InsertAsync(connection, transaction, id, checked(expectedVersion + 1), input, desired, actor, token);
        await transaction.CommitAsync(token);
        return changed;
    }

    private async Task<SimulatorConfigurationVersion> ReadCurrentAsync(SqlConnection connection, SqlTransaction transaction,
        Guid id, CancellationToken token)
    {
        await using var command = new SqlCommand(CurrentSelect, connection, transaction)
            { CommandTimeout = 3 };
        command.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = id;
        await using var reader = await command.ExecuteReaderAsync(CommandBehavior.SingleRow, token);
        if (!await reader.ReadAsync(token)) throw new SimulatorConfigurationNotFoundException();
        return Read(reader);
    }

    private static void VerifyVersion(SimulatorConfigurationVersion current, int expectedVersion)
    {
        if (expectedVersion <= 0 || current.Version != expectedVersion)
            throw new SimulatorConfigurationVersionConflictException(current.Version);
    }

    private static async Task EnsureCapacityAsync(SqlConnection connection, SqlTransaction transaction, CancellationToken token)
    {
        await using var command = new SqlCommand("SELECT COUNT_BIG(*) FROM operations.TestLabSimulatorVersions WITH (UPDLOCK,HOLDLOCK) WHERE IsCurrent=1", connection, transaction);
        var current = (long)(await command.ExecuteScalarAsync(token) ?? 0L);
        if (current >= 128) throw new SimulatorConfigurationStateConflictException("The Test Lab simulator limit of 128 is reached.");
    }

    private static async Task RetireCurrentAsync(SqlConnection connection, SqlTransaction transaction, Guid id,
        int expectedVersion, CancellationToken token)
    {
        await using var command = new SqlCommand("UPDATE operations.TestLabSimulatorVersions SET IsCurrent=0 " +
            "WHERE SimulatorId=@id AND Version=@version AND IsCurrent=1", connection, transaction);
        command.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = id;
        command.Parameters.Add("@version", SqlDbType.Int).Value = expectedVersion;
        if (await command.ExecuteNonQueryAsync(token) != 1) throw new SimulatorConfigurationVersionConflictException(expectedVersion);
    }

    private static async Task<SimulatorConfigurationVersion> InsertAsync(SqlConnection connection, SqlTransaction transaction,
        Guid id, int version, SimulatorConfigurationInput input, string state, string actor, CancellationToken token)
    {
        await using var command = new SqlCommand("""
            INSERT operations.TestLabSimulatorVersions
                (SimulatorId,Version,Name,Protocol,Endpoint,Tps,MaxPending,ResponseDelayMs,SubmitFailurePercent,
                 DeliverySuccessPercent,MinDeliveryDelayMs,MaxDeliveryDelayMs,DesiredState,IsCurrent,ChangedBy)
            OUTPUT inserted.RecordedAtUtc
            VALUES (@id,@version,@name,@protocol,@endpoint,@tps,@capacity,@responseDelay,@submitFailure,
                    @deliverySuccess,@minDeliveryDelay,@maxDeliveryDelay,@state,1,@actor);
            """, connection, transaction) { CommandTimeout = 3 };
        command.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = id;
        command.Parameters.Add("@version", SqlDbType.Int).Value = version;
        command.Parameters.Add("@name", SqlDbType.NVarChar, 64).Value = input.Name;
        command.Parameters.Add("@protocol", SqlDbType.VarChar, 16).Value = input.Protocol;
        command.Parameters.Add("@endpoint", SqlDbType.VarChar, 256).Value = input.Endpoint;
        command.Parameters.Add("@tps", SqlDbType.Int).Value = input.Tps;
        command.Parameters.Add("@capacity", SqlDbType.Int).Value = input.MaxPending;
        command.Parameters.Add("@responseDelay", SqlDbType.Int).Value = input.ResponseDelayMs;
        command.Parameters.Add("@submitFailure", SqlDbType.TinyInt).Value = input.SubmitFailurePercent;
        command.Parameters.Add("@deliverySuccess", SqlDbType.TinyInt).Value = input.DeliverySuccessPercent;
        command.Parameters.Add("@minDeliveryDelay", SqlDbType.Int).Value = input.MinDeliveryDelayMs;
        command.Parameters.Add("@maxDeliveryDelay", SqlDbType.Int).Value = input.MaxDeliveryDelayMs;
        command.Parameters.Add("@state", SqlDbType.VarChar, 16).Value = state;
        command.Parameters.Add("@actor", SqlDbType.VarChar, 128).Value = actor;
        var recorded = (DateTime)(await command.ExecuteScalarAsync(token)
            ?? throw new InvalidOperationException("The simulator version timestamp was not returned."));
        return new SimulatorConfigurationVersion(id, version, input.Name, input.Protocol, input.Endpoint, input.Tps,
            input.MaxPending, input.ResponseDelayMs, input.SubmitFailurePercent, input.DeliverySuccessPercent,
            input.MinDeliveryDelayMs, input.MaxDeliveryDelayMs, state, DateTime.SpecifyKind(recorded, DateTimeKind.Utc));
    }

    private static SimulatorConfigurationVersion Read(SqlDataReader reader) => new(
        reader.GetGuid(0), reader.GetInt32(1), reader.GetString(2), reader.GetString(3), reader.GetString(4),
        reader.GetInt32(5), reader.GetInt32(6), reader.GetInt32(7), reader.GetByte(8), reader.GetByte(9),
        reader.GetInt32(10), reader.GetInt32(11), reader.GetString(12), DateTime.SpecifyKind(reader.GetDateTime(13), DateTimeKind.Utc));
}
