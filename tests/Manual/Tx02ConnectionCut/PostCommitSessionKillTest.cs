using System.Data;
using System.Diagnostics;
using Microsoft.Data.SqlClient;
using RabbitMQ.Stream.Client;
using SmsGateway.Application;
using SmsGateway.Infrastructure;

internal static class PostCommitSessionKillTest
{
    public static async Task RunAsync(string connectionString, SqlConnection observer, StreamSystem broker,
        SqlPublicationStore store, RabbitConfirmedJournal journal, Guid eventId, string producer,
        string stream, Guid incarnation, TimeSpan timeout)
    {
        var publication = await store.ReadPendingAsync(eventId, default)
            ?? throw new InvalidOperationException("The test Outbox event is not pending.");
        var position = await journal.AppendConfirmedAsync(publication, default);
        if (position != new JournalPosition(incarnation, stream, 1))
            throw new InvalidOperationException("The journal returned an unexpected position.");
        var application = "tx02-post-commit-" + Guid.NewGuid().ToString("N");
        var builder = new SqlConnectionStringBuilder(connectionString)
        {
            ApplicationName = application, Pooling = false, ConnectRetryCount = 0
        };
        await using var victim = new SqlConnection(builder.ConnectionString);
        await victim.OpenAsync();
        var victimId = victim.ServerProcessId;
        await using var command = new SqlCommand("""
            EXEC integration.ConfirmPublication @EventId, @StreamIncarnation, @StreamPartition, @StreamOffset;
            WAITFOR DELAY '00:00:30';
            SELECT 1;
            """, victim) { CommandTimeout = 45 };
        command.Parameters.Add("@EventId", SqlDbType.UniqueIdentifier).Value = eventId;
        command.Parameters.Add("@StreamIncarnation", SqlDbType.UniqueIdentifier).Value = position.Incarnation;
        command.Parameters.Add("@StreamPartition", SqlDbType.NVarChar, 128).Value = position.Partition;
        command.Parameters.Add("@StreamOffset", SqlDbType.BigInt).Value = position.Offset;
        var response = command.ExecuteNonQueryAsync();
        var killed = false;
        try
        {
            await WaitForCommittedAndDelayedAsync(observer, eventId, position, victimId, application, response, timeout);
            await using var killer = new SqlConnection(connectionString);
            await killer.OpenAsync();
            await using var kill = new SqlCommand("""
                IF (SELECT COUNT(*) FROM sys.dm_exec_sessions s
                    JOIN sys.dm_exec_requests r ON r.session_id = s.session_id
                    WHERE s.session_id = @victim AND s.program_name = @application
                      AND r.database_id = DB_ID() AND r.wait_type LIKE 'WAITFOR%') <> 1
                    THROW 51000, 'The committed test session is no longer waiting for its response', 1;
                DECLARE @statement nvarchar(32) = N'KILL ' + CONVERT(nvarchar(10), @victim);
                EXEC sys.sp_executesql @statement;
                """, killer);
            kill.Parameters.Add("@victim", SqlDbType.Int).Value = victimId;
            kill.Parameters.Add("@application", SqlDbType.NVarChar, 128).Value = application;
            await kill.ExecuteNonQueryAsync();
            killed = true;
            try
            {
                await response.WaitAsync(timeout);
                throw new InvalidOperationException("The terminated session returned a successful response.");
            }
            catch (SqlException) when (killed) { }
        }
        finally
        {
            if (!response.IsCompleted) command.Cancel();
            try { await response.WaitAsync(timeout); }
            catch (Exception error) when (error is SqlException or OperationCanceledException or TimeoutException) { }
        }

        if (await store.ReadPendingAsync(eventId, default) is not null)
            throw new InvalidOperationException("A committed Outbox event became pending after session termination.");
        await RequireEvidenceAsync(observer, eventId, position, incarnation, expectedBudget: 3);
        var replay = new OutboxPump(new SqlPendingOutbox(connectionString, producer),
            new PublishOutboxEvent(store, journal));
        if (await replay.RunOnceAsync(1, default) != 0)
            throw new InvalidOperationException("A committed event was published again.");
        await store.ConfirmAsync(eventId, position, default);
        await RequireEvidenceAsync(observer, eventId, position, incarnation, expectedBudget: 3);
        try
        {
            await store.ConfirmAsync(eventId, position with { Offset = 2 }, default);
            throw new InvalidOperationException("SQL accepted conflicting publication evidence.");
        }
        catch (SqlException error) when (error.Number == 51031) { }
        if (await new StreamEventPositionReader(broker).ResolveAsync(stream, incarnation, publication, 2, default)
            != position)
            throw new InvalidOperationException("The journal position changed after SQL recovery.");
        Console.WriteLine("POST_COMMIT_SESSION_KILLED_SQL_EVIDENCE_UNIQUE_OUTBOX_PUBLISHED_BUDGET_UNCHANGED");
    }

    private static async Task WaitForCommittedAndDelayedAsync(SqlConnection observer, Guid eventId,
        JournalPosition position, int victimId, string application, Task response, TimeSpan timeout)
    {
        var elapsed = Stopwatch.StartNew();
        await using var query = new SqlCommand("""
            SELECT CASE WHEN EXISTS (
                SELECT 1 FROM integration.PublicationConfirmations c
                JOIN integration.OutboxEvents o ON o.EventId = c.EventId
                WHERE c.EventId = @event AND c.StreamIncarnation = @incarnation
                  AND c.StreamPartition = @stream AND c.StreamOffset = @offset
                  AND o.PublishedAt = c.ConfirmedAt)
                AND EXISTS (
                    SELECT 1 FROM sys.dm_exec_sessions s
                    JOIN sys.dm_exec_requests r ON r.session_id = s.session_id
                    WHERE s.session_id = @victim AND s.program_name = @application
                      AND r.database_id = DB_ID() AND r.wait_type LIKE 'WAITFOR%')
                THEN 1 ELSE 0 END;
            """, observer);
        query.Parameters.Add("@event", SqlDbType.UniqueIdentifier).Value = eventId;
        query.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = position.Incarnation;
        query.Parameters.Add("@stream", SqlDbType.NVarChar, 128).Value = position.Partition;
        query.Parameters.Add("@offset", SqlDbType.BigInt).Value = position.Offset;
        query.Parameters.Add("@victim", SqlDbType.Int).Value = victimId;
        query.Parameters.Add("@application", SqlDbType.NVarChar, 128).Value = application;
        while (elapsed.Elapsed < timeout)
        {
            if (response.IsCompleted)
                throw new InvalidOperationException("SQL responded before the post-commit cut.");
            if (await query.ExecuteScalarAsync() is 1) return;
            await Task.Delay(50);
        }
        throw new TimeoutException("The committed SQL session was not observed waiting before response.");
    }

    private static async Task RequireEvidenceAsync(SqlConnection observer, Guid eventId,
        JournalPosition position, Guid incarnation, int expectedBudget)
    {
        await using var query = new SqlCommand("""
            SELECT (SELECT COUNT(*) FROM integration.PublicationConfirmations c
                JOIN integration.OutboxEvents o ON o.EventId = c.EventId
                WHERE c.EventId = @event AND c.StreamIncarnation = @incarnation
                  AND c.StreamPartition = @stream AND c.StreamOffset = @offset
                  AND o.PublishedAt = c.ConfirmedAt),
                (SELECT Reserved FROM integration.StreamRelayBudgets WHERE Incarnation = @incarnation);
            """, observer);
        query.Parameters.Add("@event", SqlDbType.UniqueIdentifier).Value = eventId;
        query.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = incarnation;
        query.Parameters.Add("@stream", SqlDbType.NVarChar, 128).Value = position.Partition;
        query.Parameters.Add("@offset", SqlDbType.BigInt).Value = position.Offset;
        await using var row = await query.ExecuteReaderAsync();
        if (!await row.ReadAsync() || row.GetInt32(0) != 1 || row.GetInt32(1) != expectedBudget)
            throw new InvalidOperationException("Committed SQL evidence or reserved budget changed during replay.");
    }
}
