using System.Data;
using System.Text;
using System.Text.RegularExpressions;
using Microsoft.Data.SqlClient;

internal sealed class PilotSql(string connection, Guid run, string stream, int expected, int targetTps)
{
    private int receipts;
    public int Receipts => Volatile.Read(ref receipts);

    private async Task<SqlConnection> OpenAsync()
    {
        var db = new SqlConnection(connection);
        await db.OpenAsync();
        return db;
    }

    public async Task InitializeAsync()
    {
        await using var db = await OpenAsync();
        await using (var schema = new SqlCommand("""
            IF SCHEMA_ID('operations') IS NULL THROW 51000, 'Development schema missing', 1;
            IF OBJECT_ID('operations.SmppPilotRuns','U') IS NULL
                CREATE TABLE operations.SmppPilotRuns (
                    RunId uniqueidentifier NOT NULL PRIMARY KEY, StreamName varchar(80) NOT NULL UNIQUE,
                    Expected int NOT NULL, TargetTps int NOT NULL, StartedAt datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
                    FinishedAt datetime2(3) NULL, CONSTRAINT CK_SmppPilotRuns_Expected CHECK (Expected BETWEEN 1 AND 10000)
                );
            IF OBJECT_ID('operations.SmppPilotMessages','U') IS NULL
                CREATE TABLE operations.SmppPilotMessages (
                    RunId uniqueidentifier NOT NULL REFERENCES operations.SmppPilotRuns(RunId), Ordinal int NOT NULL,
                    Recipient varchar(20) NOT NULL, Payload varchar(100) NOT NULL,
                    JournalConfirmedAt datetime2(3) NULL, IntentAt datetime2(3) NULL,
                    SubmitStatus bigint NULL, ProviderMessageId varchar(128) NULL, SubmitRecordedAt datetime2(3) NULL,
                    CONSTRAINT PK_SmppPilotMessages PRIMARY KEY (RunId, Ordinal)
                );
            IF OBJECT_ID('operations.SmppPilotReceipts','U') IS NULL
                CREATE TABLE operations.SmppPilotReceipts (
                    ReceiptId uniqueidentifier NOT NULL PRIMARY KEY, RunId uniqueidentifier NOT NULL REFERENCES operations.SmppPilotRuns(RunId),
                    RawPayload varbinary(max) NOT NULL, ReceivedAt datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
                    CONSTRAINT CK_SmppPilotReceipts_Size CHECK (DATALENGTH(RawPayload) BETWEEN 1 AND 16384)
                );
            IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id=OBJECT_ID('operations.SmppPilotReceipts') AND name='IX_SmppPilotReceipts_Run')
                CREATE INDEX IX_SmppPilotReceipts_Run ON operations.SmppPilotReceipts(RunId);
            IF COL_LENGTH('operations.SmppPilotReceipts','ProviderMessageId') IS NULL
                ALTER TABLE operations.SmppPilotReceipts ADD ProviderMessageId varchar(128) NULL, DeliveryState varchar(16) NULL;
            IF COL_LENGTH('operations.SmppPilotMessages','DlrState') IS NULL
                ALTER TABLE operations.SmppPilotMessages ADD DlrState varchar(16) NULL;
            """, db)) await schema.ExecuteNonQueryAsync();
        await using (var insert = new SqlCommand("INSERT operations.SmppPilotRuns(RunId,StreamName,Expected,TargetTps) VALUES(@run,@stream,@expected,@tps)", db))
        {
            insert.Parameters.Add("@run", SqlDbType.UniqueIdentifier).Value = run;
            insert.Parameters.Add("@stream", SqlDbType.VarChar, 80).Value = stream;
            insert.Parameters.Add("@expected", SqlDbType.Int).Value = expected;
            insert.Parameters.Add("@tps", SqlDbType.Int).Value = targetTps;
            await insert.ExecuteNonQueryAsync();
        }
        var rows = new DataTable();
        rows.Columns.Add("RunId", typeof(Guid)); rows.Columns.Add("Ordinal", typeof(int));
        rows.Columns.Add("Recipient", typeof(string)); rows.Columns.Add("Payload", typeof(string));
        for (var ordinal = 1; ordinal <= expected; ordinal++)
            rows.Rows.Add(run, ordinal, "12025550123", $"PILOT {run:N} {ordinal:D5}");
        using var bulk = new SqlBulkCopy(db) { DestinationTableName = "operations.SmppPilotMessages", BatchSize = 1000, BulkCopyTimeout = 60 };
        foreach (DataColumn column in rows.Columns) bulk.ColumnMappings.Add(column.ColumnName, column.ColumnName);
        await bulk.WriteToServerAsync(rows);
    }

    public async Task MarkPublishedAsync(int first, int last)
    {
        await using var db = await OpenAsync();
        await using var command = new SqlCommand("""
            UPDATE operations.SmppPilotMessages SET JournalConfirmedAt=SYSUTCDATETIME()
            WHERE RunId=@run AND Ordinal BETWEEN @first AND @last AND JournalConfirmedAt IS NULL;
            """, db);
        command.Parameters.Add("@run", SqlDbType.UniqueIdentifier).Value = run;
        command.Parameters.Add("@first", SqlDbType.Int).Value = first;
        command.Parameters.Add("@last", SqlDbType.Int).Value = last;
        if (await command.ExecuteNonQueryAsync() != last - first + 1)
            throw new InvalidOperationException("Publication SQL count mismatch.");
    }

    public async Task MarkIntentsAsync()
    {
        await using var db = await OpenAsync();
        await using var command = new SqlCommand("""
            UPDATE operations.SmppPilotMessages SET IntentAt=SYSUTCDATETIME()
            WHERE RunId=@run AND JournalConfirmedAt IS NOT NULL AND IntentAt IS NULL;
            """, db);
        command.Parameters.Add("@run", SqlDbType.UniqueIdentifier).Value = run;
        if (await command.ExecuteNonQueryAsync() != expected)
            throw new InvalidOperationException("Not every message has a confirmed stream publication.");
    }

    public async Task StoreReceiptAsync(byte[] body)
    {
        if (body.Length is < 1 or > 16384) throw new InvalidDataException("Invalid receipt payload.");
        var decoded = Encoding.ASCII.GetString(body);
        var id = Regex.Match(decoded, @"id:([^\s\0]+)");
        var state = Regex.Match(decoded, @"\bstat:([A-Z]+)");
        await using var db = await OpenAsync();
        await using var command = new SqlCommand("""
            INSERT operations.SmppPilotReceipts(ReceiptId,RunId,RawPayload,ProviderMessageId,DeliveryState)
            VALUES(@id,@run,@raw,@provider,@state)
            """, db);
        command.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = Guid.NewGuid();
        command.Parameters.Add("@run", SqlDbType.UniqueIdentifier).Value = run;
        command.Parameters.Add("@raw", SqlDbType.VarBinary, -1).Value = body;
        command.Parameters.Add("@provider", SqlDbType.VarChar, 128).Value = id.Success && id.Groups[1].Value.Length <= 128
            ? id.Groups[1].Value : DBNull.Value;
        command.Parameters.Add("@state", SqlDbType.VarChar, 16).Value = state.Success && state.Groups[1].Value.Length <= 16
            ? state.Groups[1].Value : DBNull.Value;
        await command.ExecuteNonQueryAsync();
        Interlocked.Increment(ref receipts);
    }

    public async Task RecordResultsAsync(List<SmppResult> results)
    {
        await using var db = await OpenAsync();
        await using (var temp = new SqlCommand("CREATE TABLE #PilotResults(Ordinal int PRIMARY KEY, Status bigint NOT NULL, ProviderId varchar(128) NULL);", db))
            await temp.ExecuteNonQueryAsync();
        var rows = new DataTable();
        rows.Columns.Add("Ordinal", typeof(int)); rows.Columns.Add("Status", typeof(long)); rows.Columns.Add("ProviderId", typeof(string));
        foreach (var result in results)
        {
            if (result.Ordinal is < 1 or > 10000 || result.ProviderId?.Length > 128)
                throw new InvalidDataException("Invalid provider result.");
            rows.Rows.Add(result.Ordinal, (long)result.Status, (object?)result.ProviderId ?? DBNull.Value);
        }
        using (var bulk = new SqlBulkCopy(db) { DestinationTableName = "#PilotResults", BatchSize = 1000 })
        {
            foreach (DataColumn column in rows.Columns) bulk.ColumnMappings.Add(column.ColumnName, column.ColumnName);
            await bulk.WriteToServerAsync(rows);
        }
        await using var update = new SqlCommand("""
            UPDATE m SET SubmitStatus=r.Status, ProviderMessageId=r.ProviderId, SubmitRecordedAt=SYSUTCDATETIME()
            FROM operations.SmppPilotMessages m JOIN #PilotResults r ON r.Ordinal=m.Ordinal
            WHERE m.RunId=@run AND m.IntentAt IS NOT NULL AND m.SubmitStatus IS NULL;
            """, db);
        update.Parameters.Add("@run", SqlDbType.UniqueIdentifier).Value = run;
        if (await update.ExecuteNonQueryAsync() != results.Count)
            throw new InvalidOperationException("Submit result SQL count mismatch.");
        await using var correlate = new SqlCommand("""
            IF EXISTS (SELECT ProviderMessageId FROM operations.SmppPilotMessages
                WHERE RunId=@run AND SubmitStatus=0 GROUP BY ProviderMessageId HAVING COUNT(*)>1)
                THROW 51000, 'Provider reused a message ID within this run', 1;
            UPDATE m SET DlrState=r.DeliveryState FROM operations.SmppPilotMessages m
            JOIN operations.SmppPilotReceipts r ON r.RunId=m.RunId AND r.ProviderMessageId=m.ProviderMessageId
            WHERE m.RunId=@run AND m.SubmitStatus=0 AND r.DeliveryState IS NOT NULL;
            """, db);
        correlate.Parameters.Add("@run", SqlDbType.UniqueIdentifier).Value = run;
        await correlate.ExecuteNonQueryAsync();
    }

    public async Task FinishAsync()
    {
        await using var db = await OpenAsync();
        await using var command = new SqlCommand("""
            UPDATE operations.SmppPilotRuns SET FinishedAt=SYSUTCDATETIME() WHERE RunId=@run;
            SELECT (SELECT COUNT(*) FROM operations.SmppPilotMessages WHERE RunId=@run),
                   (SELECT COUNT(*) FROM operations.SmppPilotMessages WHERE RunId=@run AND JournalConfirmedAt IS NOT NULL),
                   (SELECT COUNT(*) FROM operations.SmppPilotMessages WHERE RunId=@run AND IntentAt IS NOT NULL),
                   (SELECT COUNT(*) FROM operations.SmppPilotMessages WHERE RunId=@run AND SubmitStatus=0),
                   (SELECT COUNT(*) FROM operations.SmppPilotMessages WHERE RunId=@run AND SubmitStatus IS NOT NULL AND SubmitStatus<>0),
                   (SELECT COUNT(*) FROM operations.SmppPilotReceipts WHERE RunId=@run),
                   (SELECT COUNT(*) FROM operations.SmppPilotMessages WHERE RunId=@run AND DlrState='DELIVRD');
            """, db);
        command.Parameters.Add("@run", SqlDbType.UniqueIdentifier).Value = run;
        await using var row = await command.ExecuteReaderAsync();
        if (!await row.ReadAsync()) throw new InvalidOperationException("Pilot SQL result missing.");
        Console.WriteLine($"PILOT_SQL_COUNTS admitted={row.GetInt32(0)} streamConfirmed={row.GetInt32(1)} intents={row.GetInt32(2)} accepted={row.GetInt32(3)} rejected={row.GetInt32(4)} rawDlr={row.GetInt32(5)} delivered={row.GetInt32(6)}");
    }
}
