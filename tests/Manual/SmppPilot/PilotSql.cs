using System.Data;
using System.Text;
using System.Text.RegularExpressions;
using Microsoft.Data.SqlClient;

internal sealed class PilotSql(string connection, Guid run, string stream, int expected, int targetTps,
    string messageText, Guid? channelId, int? channelVersion)
{
    private int receipts;
    public int Receipts => Volatile.Read(ref receipts);

    private async Task<SqlConnection> OpenAsync()
    {
        var db = new SqlConnection(connection);
        await db.OpenAsync();
        return db;
    }

    public async Task<int> ReadRemainingAsync()
    {
        await using var db = await OpenAsync();
        await using var command = new SqlCommand("SELECT COUNT(*) FROM operations.SmppPilotMessages WHERE RunId=@run AND DlrState IS NULL", db);
        command.Parameters.Add("@run", SqlDbType.UniqueIdentifier).Value = run;
        return (int)(await command.ExecuteScalarAsync() ?? 0);
    }

    public async Task<int> ReadAcceptedWithoutDlrAsync()
    {
        await using var db = await OpenAsync();
        await using var command = new SqlCommand("SELECT COUNT(*) FROM operations.SmppPilotMessages WHERE RunId=@run AND SubmitStatus=0 AND DlrState IS NULL", db);
        command.Parameters.Add("@run", SqlDbType.UniqueIdentifier).Value = run;
        return (int)(await command.ExecuteScalarAsync() ?? 0);
    }

    public async Task<(HashSet<string> Accepted, HashSet<string> Pending)> ReadProviderMessageIdsAsync()
    {
        var accepted = new HashSet<string>(StringComparer.Ordinal);
        var pending = new HashSet<string>(StringComparer.Ordinal);
        await using var db = await OpenAsync();
        await using var command = new SqlCommand("""
            SELECT ProviderMessageId,DlrState FROM operations.SmppPilotMessages
            WHERE RunId=@run AND SubmitStatus=0 AND ProviderMessageId IS NOT NULL;
            """, db);
        command.Parameters.Add("@run", SqlDbType.UniqueIdentifier).Value = run;
        await using var rows = await command.ExecuteReaderAsync();
        while (await rows.ReadAsync())
        {
            var providerMessageId = rows.GetString(0);
            accepted.Add(providerMessageId);
            if (rows.IsDBNull(1)) pending.Add(providerMessageId);
        }
        return (accepted, pending);
    }

    public static async Task<(string Stream, int Expected, int Tps)> ReadRunAsync(string connection, Guid run)
    {
        await using var db = new SqlConnection(connection);
        await db.OpenAsync();
        await using var command = new SqlCommand("SELECT StreamName,Expected,TargetTps FROM operations.SmppPilotRuns WHERE RunId=@run", db);
        command.Parameters.Add("@run", SqlDbType.UniqueIdentifier).Value = run;
        await using var row = await command.ExecuteReaderAsync();
        if (!await row.ReadAsync()) throw new InvalidOperationException("SMPP pilot run does not exist in development SQL.");
        return (row.GetString(0), row.GetInt32(1), row.GetInt32(2));
    }

    public async Task EnsureDrainSchemaAsync()
    {
        await using var db = await OpenAsync();
        await using var command = new SqlCommand("""
            IF OBJECT_ID('operations.SmppPilotRuns','U') IS NULL OR OBJECT_ID('operations.SmppPilotReceipts','U') IS NULL
                THROW 51000, 'SMPP pilot tables are not installed in development SQL.', 1;
            IF COL_LENGTH('operations.SmppPilotReceipts','ProviderMessageId') IS NULL
                ALTER TABLE operations.SmppPilotReceipts ADD ProviderMessageId varchar(128) NULL, DeliveryState varchar(16) NULL;
            IF COL_LENGTH('operations.SmppPilotMessages','DlrState') IS NULL
                ALTER TABLE operations.SmppPilotMessages ADD DlrState varchar(16) NULL;
            IF COL_LENGTH('operations.SmppPilotReceipts','PayloadHash') IS NULL
                ALTER TABLE operations.SmppPilotReceipts ADD PayloadHash binary(32) NULL;
            IF COL_LENGTH('operations.SmppPilotRuns','DlrQueueName') IS NULL
                ALTER TABLE operations.SmppPilotRuns ADD DlrQueueName varchar(128) NULL;
            IF COL_LENGTH('operations.SmppPilotRuns','DlrReceived') IS NULL
                ALTER TABLE operations.SmppPilotRuns ADD DlrReceived int NULL;
            IF COL_LENGTH('operations.SmppPilotRuns','DlrStored') IS NULL
                ALTER TABLE operations.SmppPilotRuns ADD DlrStored int NULL;
            IF COL_LENGTH('operations.SmppPilotRuns','DlrLastPolledAt') IS NULL
                ALTER TABLE operations.SmppPilotRuns ADD DlrLastPolledAt datetime2(3) NULL;
            IF COL_LENGTH('operations.SmppPilotRuns','DlrBindMode') IS NULL
                ALTER TABLE operations.SmppPilotRuns ADD DlrBindMode varchar(16) NULL;
            IF COL_LENGTH('operations.SmppPilotRuns','DlrBindResponseCommand') IS NULL
                ALTER TABLE operations.SmppPilotRuns ADD DlrBindResponseCommand bigint NULL;
            IF COL_LENGTH('operations.SmppPilotRuns','DlrBindStatus') IS NULL
                ALTER TABLE operations.SmppPilotRuns ADD DlrBindStatus bigint NULL;
            IF COL_LENGTH('operations.SmppPilotRuns','DlrEnquireSent') IS NULL
                ALTER TABLE operations.SmppPilotRuns ADD DlrEnquireSent int NULL;
            IF COL_LENGTH('operations.SmppPilotRuns','DlrEnquireResponses') IS NULL
                ALTER TABLE operations.SmppPilotRuns ADD DlrEnquireResponses int NULL;
            IF COL_LENGTH('operations.SmppPilotRuns','DlrDrainDurationMs') IS NULL
                ALTER TABLE operations.SmppPilotRuns ADD DlrDrainDurationMs bigint NULL;
            IF COL_LENGTH('operations.SmppPilotRuns','DlrDrainEndReason') IS NULL
                ALTER TABLE operations.SmppPilotRuns ADD DlrDrainEndReason varchar(32) NULL;
            """, db);
        await command.ExecuteNonQueryAsync();
        await using var index = new SqlCommand("""
            IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id=OBJECT_ID('operations.SmppPilotReceipts') AND name='UX_SmppPilotReceipts_RunHash')
                CREATE UNIQUE INDEX UX_SmppPilotReceipts_RunHash ON operations.SmppPilotReceipts(RunId,PayloadHash) WHERE PayloadHash IS NOT NULL;
            """, db);
        await index.ExecuteNonQueryAsync();
    }

    public async Task RecordDlrDrainAsync(string queueName, int received, int stored, string bindMode = "transceiver",
        uint? bindResponseCommand = 0x80000009, uint? bindStatus = 0, int enquireSent = 0,
        int enquireResponses = 0, long? durationMs = null, string endReason = "submit_complete")
    {
        await using var db = await OpenAsync();
        await using var command = new SqlCommand("""
            UPDATE operations.SmppPilotRuns SET DlrQueueName=@queue,DlrReceived=@received,DlrStored=@stored,
                DlrLastPolledAt=SYSUTCDATETIME(),DlrBindMode=@mode,DlrBindResponseCommand=@bindCommand,
                DlrBindStatus=@bindStatus,DlrEnquireSent=@enquireSent,DlrEnquireResponses=@enquireResponses,
                DlrDrainDurationMs=@duration,DlrDrainEndReason=@reason
            WHERE RunId=@run;
            """, db);
        command.Parameters.Add("@queue", SqlDbType.VarChar, 128).Value = queueName;
        command.Parameters.Add("@received", SqlDbType.Int).Value = received;
        command.Parameters.Add("@stored", SqlDbType.Int).Value = stored;
        command.Parameters.Add("@mode", SqlDbType.VarChar, 16).Value = bindMode;
        command.Parameters.Add("@bindCommand", SqlDbType.BigInt).Value = bindResponseCommand is { } responseCommand ? (object)(long)responseCommand : DBNull.Value;
        command.Parameters.Add("@bindStatus", SqlDbType.BigInt).Value = bindStatus is { } status ? (object)(long)status : DBNull.Value;
        command.Parameters.Add("@enquireSent", SqlDbType.Int).Value = enquireSent;
        command.Parameters.Add("@enquireResponses", SqlDbType.Int).Value = enquireResponses;
        command.Parameters.Add("@duration", SqlDbType.BigInt).Value = durationMs is { } duration ? (object)duration : DBNull.Value;
        command.Parameters.Add("@reason", SqlDbType.VarChar, 32).Value = endReason;
        command.Parameters.Add("@run", SqlDbType.UniqueIdentifier).Value = run;
        if (await command.ExecuteNonQueryAsync() != 1) throw new InvalidOperationException("SMPP DLR drain run is missing from SQL.");
    }

    public async Task InitializeAsync(IReadOnlyList<string>? recipients = null)
    {
        if (recipients is not null && recipients.Count != expected)
            throw new InvalidDataException("Recipient file row count does not match the requested test count.");
        await using var db = await OpenAsync();
        await using (var schema = new SqlCommand("""
            IF SCHEMA_ID('operations') IS NULL THROW 51000, 'Development schema missing', 1;
            IF OBJECT_ID('operations.SmppPilotRuns','U') IS NULL
                CREATE TABLE operations.SmppPilotRuns (
                    RunId uniqueidentifier NOT NULL PRIMARY KEY, StreamName varchar(80) NOT NULL UNIQUE,
                    Expected int NOT NULL, TargetTps int NOT NULL, StartedAt datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
                    FinishedAt datetime2(3) NULL, ChannelId uniqueidentifier NULL, ChannelVersion int NULL,
                    CONSTRAINT CK_SmppPilotRuns_Expected CHECK (Expected BETWEEN 1 AND 10000)
                );
            IF COL_LENGTH('operations.SmppPilotRuns','ChannelId') IS NULL
                ALTER TABLE operations.SmppPilotRuns ADD ChannelId uniqueidentifier NULL;
            IF COL_LENGTH('operations.SmppPilotRuns','ChannelVersion') IS NULL
                ALTER TABLE operations.SmppPilotRuns ADD ChannelVersion int NULL;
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
            IF COL_LENGTH('operations.SmppPilotReceipts','PayloadHash') IS NULL
                ALTER TABLE operations.SmppPilotReceipts ADD PayloadHash binary(32) NULL;
            """, db)) await schema.ExecuteNonQueryAsync();
        await using (var index = new SqlCommand("""
            IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id=OBJECT_ID('operations.SmppPilotReceipts') AND name='UX_SmppPilotReceipts_RunHash')
                CREATE UNIQUE INDEX UX_SmppPilotReceipts_RunHash ON operations.SmppPilotReceipts(RunId,PayloadHash) WHERE PayloadHash IS NOT NULL;
            """, db)) await index.ExecuteNonQueryAsync();
        await using (var insert = new SqlCommand("INSERT operations.SmppPilotRuns(RunId,StreamName,Expected,TargetTps,ChannelId,ChannelVersion) VALUES(@run,@stream,@expected,@tps,@channel,@version)", db))
        {
            insert.Parameters.Add("@run", SqlDbType.UniqueIdentifier).Value = run;
            insert.Parameters.Add("@stream", SqlDbType.VarChar, 80).Value = stream;
            insert.Parameters.Add("@expected", SqlDbType.Int).Value = expected;
            insert.Parameters.Add("@tps", SqlDbType.Int).Value = targetTps;
            insert.Parameters.Add("@channel", SqlDbType.UniqueIdentifier).Value = (object?)channelId ?? DBNull.Value;
            insert.Parameters.Add("@version", SqlDbType.Int).Value = (object?)channelVersion ?? DBNull.Value;
            await insert.ExecuteNonQueryAsync();
        }
        var rows = new DataTable();
        rows.Columns.Add("RunId", typeof(Guid)); rows.Columns.Add("Ordinal", typeof(int));
        rows.Columns.Add("Recipient", typeof(string)); rows.Columns.Add("Payload", typeof(string));
        for (var ordinal = 1; ordinal <= expected; ordinal++)
            rows.Rows.Add(run, ordinal, recipients?[ordinal - 1] ?? "12025550123", $"{messageText} {run:N} {ordinal:D5}");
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
            INSERT operations.SmppPilotReceipts(ReceiptId,RunId,RawPayload,ProviderMessageId,DeliveryState,PayloadHash)
            SELECT @id,@run,@raw,@provider,@state,@hash
            WHERE NOT EXISTS (SELECT 1 FROM operations.SmppPilotReceipts WITH (UPDLOCK,HOLDLOCK)
                WHERE RunId=@run AND PayloadHash=@hash)
            """, db);
        var hash = System.Security.Cryptography.SHA256.HashData(body);
        command.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = ReceiptId(hash);
        command.Parameters.Add("@run", SqlDbType.UniqueIdentifier).Value = run;
        command.Parameters.Add("@raw", SqlDbType.VarBinary, -1).Value = body;
        command.Parameters.Add("@provider", SqlDbType.VarChar, 128).Value = id.Success && id.Groups[1].Value.Length <= 128
            ? id.Groups[1].Value : DBNull.Value;
        command.Parameters.Add("@state", SqlDbType.VarChar, 16).Value = state.Success && state.Groups[1].Value.Length <= 16
            ? state.Groups[1].Value : DBNull.Value;
        command.Parameters.Add("@hash", SqlDbType.Binary, 32).Value = hash;
        var stored = await command.ExecuteNonQueryAsync();
        if (stored == 1) Interlocked.Increment(ref receipts);
    }

    public async Task<int> StoreReceiptBatchAsync(IReadOnlyCollection<byte[]> payloads)
    {
        if (payloads.Count == 0) return 0;
        await using var db = await OpenAsync();
        await using (var create = new SqlCommand("CREATE TABLE #PilotReceiptBatch(Hash binary(32) PRIMARY KEY, ReceiptId uniqueidentifier NOT NULL, RawPayload varbinary(max) NOT NULL, ProviderId varchar(128) NULL, State varchar(16) NULL);", db))
            await create.ExecuteNonQueryAsync();
        var rows = new DataTable();
        rows.Columns.Add("Hash", typeof(byte[])); rows.Columns.Add("ReceiptId", typeof(Guid));
        rows.Columns.Add("RawPayload", typeof(byte[])); rows.Columns.Add("ProviderId", typeof(string)); rows.Columns.Add("State", typeof(string));
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var payload in payloads)
        {
            if (payload.Length is < 1 or > 16384) throw new InvalidDataException("Invalid SMPP DLR body length.");
            var hash = System.Security.Cryptography.SHA256.HashData(payload);
            if (!seen.Add(Convert.ToHexString(hash))) continue;
            var text = Encoding.ASCII.GetString(payload);
            var id = Regex.Match(text, @"id:([^\s\0]+)");
            var state = Regex.Match(text, @"\bstat:([A-Z]+)");
            rows.Rows.Add(hash, ReceiptId(hash), payload,
                id.Success && id.Groups[1].Value.Length <= 128 ? id.Groups[1].Value : DBNull.Value,
                state.Success && state.Groups[1].Value.Length <= 16 ? state.Groups[1].Value : DBNull.Value);
        }
        using (var bulk = new SqlBulkCopy(db) { DestinationTableName = "#PilotReceiptBatch", BatchSize = 250, BulkCopyTimeout = 30 })
        {
            foreach (DataColumn column in rows.Columns) bulk.ColumnMappings.Add(column.ColumnName, column.ColumnName);
            await bulk.WriteToServerAsync(rows);
        }
        await using var persist = new SqlCommand("""
            SET XACT_ABORT ON; BEGIN TRAN;
            DECLARE @inserted int;
            INSERT operations.SmppPilotReceipts(ReceiptId,RunId,RawPayload,ProviderMessageId,DeliveryState,PayloadHash)
            SELECT b.ReceiptId,@run,b.RawPayload,b.ProviderId,b.State,b.Hash FROM #PilotReceiptBatch b
            WHERE NOT EXISTS (SELECT 1 FROM operations.SmppPilotReceipts r WITH (UPDLOCK,HOLDLOCK)
                WHERE r.RunId=@run AND r.PayloadHash=b.Hash);
            SET @inserted=@@ROWCOUNT;
            UPDATE m SET DlrState=b.State FROM operations.SmppPilotMessages m
            JOIN #PilotReceiptBatch b ON b.ProviderId=m.ProviderMessageId
            WHERE m.RunId=@run AND b.State IS NOT NULL AND m.DlrState IS NULL;
            COMMIT;
            SELECT @inserted;
            """, db);
        persist.Parameters.Add("@run", SqlDbType.UniqueIdentifier).Value = run;
        var inserted = (int)(await persist.ExecuteScalarAsync() ?? 0);
        Interlocked.Add(ref receipts, inserted);
        return inserted;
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

    private Guid ReceiptId(byte[] payloadHash)
    {
        var identity = new byte[16 + payloadHash.Length];
        run.TryWriteBytes(identity);
        payloadHash.CopyTo(identity, 16);
        var hash = System.Security.Cryptography.SHA256.HashData(identity);
        return new Guid(hash.AsSpan(0, 16));
    }
}
