using System.Data;
using System.Diagnostics;
using Microsoft.Data.SqlClient;
using SmsGateway.Application;

// Test-only adapter: hold this Outbox row, run the real confirmation procedure in one named,
// non-pooled session, and terminate exactly that blocked session before it can commit.
internal sealed class SessionKillPublicationStore(string connectionString, TimeSpan timeout) : IPublicationStore
{
    public Task<PublicationEvent?> ReadPendingAsync(Guid eventId, CancellationToken token) =>
        throw new NotSupportedException("The session-kill adapter is only used for SQL confirmation.");

    public async Task ConfirmAsync(Guid eventId, JournalPosition position, CancellationToken token)
    {
        var application = "tx02-confirm-kill-" + Guid.NewGuid().ToString("N");
        var victimConnection = new SqlConnectionStringBuilder(connectionString)
        {
            ApplicationName = application,
            Pooling = false,
            ConnectRetryCount = 0
        };
        await using var blocker = new SqlConnection(connectionString);
        await blocker.OpenAsync(token);
        await using var held = (SqlTransaction)await blocker.BeginTransactionAsync(token);
        try
        {
            await using (var rowLock = new SqlCommand("""
                SELECT EventId FROM integration.OutboxEvents WITH (XLOCK, HOLDLOCK) WHERE EventId = @event;
                """, blocker, held))
            {
                rowLock.Parameters.Add("@event", SqlDbType.UniqueIdentifier).Value = eventId;
                if (await rowLock.ExecuteScalarAsync(token) is not Guid locked || locked != eventId)
                    throw new InvalidOperationException("The dedicated test Outbox row could not be locked.");
            }

            await using var victim = new SqlConnection(victimConnection.ConnectionString);
            await victim.OpenAsync(token);
            var victimId = victim.ServerProcessId;
            await using var confirmation = new SqlCommand("integration.ConfirmPublication", victim)
            {
                CommandType = CommandType.StoredProcedure,
                CommandTimeout = Math.Max(30, (int)timeout.TotalSeconds * 2)
            };
            confirmation.Parameters.Add("@EventId", SqlDbType.UniqueIdentifier).Value = eventId;
            confirmation.Parameters.Add("@StreamIncarnation", SqlDbType.UniqueIdentifier).Value = position.Incarnation;
            confirmation.Parameters.Add("@StreamPartition", SqlDbType.NVarChar, 128).Value = position.Partition;
            confirmation.Parameters.Add("@StreamOffset", SqlDbType.BigInt).Value = position.Offset;

            var inFlight = confirmation.ExecuteNonQueryAsync(token);
            try
            {
                await using var operatorConnection = new SqlConnection(connectionString);
                await operatorConnection.OpenAsync(token);
                await WaitForTargetLockAsync(operatorConnection, victimId, blocker.ServerProcessId,
                    application, inFlight, token);
                await using var kill = new SqlCommand("""
                    IF (SELECT COUNT(*) FROM sys.dm_exec_sessions s
                        JOIN sys.dm_exec_requests r ON r.session_id = s.session_id
                        WHERE s.session_id = @victim AND s.program_name = @application
                          AND r.database_id = DB_ID() AND r.blocking_session_id = @blocker
                          AND r.wait_type LIKE 'LCK_M_%') <> 1
                        THROW 51000, 'The dedicated confirmation session is not blocked by this test', 1;
                    DECLARE @statement nvarchar(32) = N'KILL ' + CONVERT(nvarchar(10), @victim);
                    EXEC sys.sp_executesql @statement;
                    """, operatorConnection);
                kill.Parameters.Add("@victim", SqlDbType.Int).Value = victimId;
                kill.Parameters.Add("@blocker", SqlDbType.Int).Value = blocker.ServerProcessId;
                kill.Parameters.Add("@application", SqlDbType.NVarChar, 128).Value = application;
                await kill.ExecuteNonQueryAsync(token);
                await inFlight.WaitAsync(timeout, token);
                throw new InvalidOperationException("The killed confirmation session returned success.");
            }
            finally
            {
                if (!inFlight.IsCompleted)
                    confirmation.Cancel();
                try { await inFlight.WaitAsync(timeout, CancellationToken.None); }
                catch (Exception error) when (error is SqlException or OperationCanceledException or TimeoutException) { }
            }
        }
        finally
        {
            await held.RollbackAsync(CancellationToken.None);
        }
    }

    private async Task WaitForTargetLockAsync(SqlConnection observer, int victim, int blocker,
        string application, Task inFlight, CancellationToken token)
    {
        var elapsed = Stopwatch.StartNew();
        await using var query = new SqlCommand("""
            SELECT COUNT(*) FROM sys.dm_exec_sessions s
            JOIN sys.dm_exec_requests r ON r.session_id = s.session_id
            WHERE s.session_id = @victim AND s.program_name = @application
              AND r.database_id = DB_ID() AND r.blocking_session_id = @blocker
              AND r.wait_type LIKE 'LCK_M_%';
            """, observer);
        query.Parameters.Add("@victim", SqlDbType.Int).Value = victim;
        query.Parameters.Add("@blocker", SqlDbType.Int).Value = blocker;
        query.Parameters.Add("@application", SqlDbType.NVarChar, 128).Value = application;
        while (elapsed.Elapsed < timeout)
        {
            if (inFlight.IsCompleted)
                throw new InvalidOperationException("Confirmation completed before the dedicated SQL cut.");
            if (await query.ExecuteScalarAsync(token) is 1)
                return;
            await Task.Delay(50, token);
        }
        throw new TimeoutException("The dedicated confirmation session did not block on its Outbox row.");
    }
}
