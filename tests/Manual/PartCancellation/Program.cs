using System.Data;
using System.Diagnostics;
using System.Reflection;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using SmsGateway.Application;
using SmsGateway.Domain;
using SmsGateway.Infrastructure;

var connectionString = Environment.GetEnvironmentVariable("TX02_SQL_CONNECTION")
    ?? throw new InvalidOperationException("Set TX02_SQL_CONNECTION to the development database.");
if (!new SqlConnectionStringBuilder(connectionString).InitialCatalog.Equals("SmsGatewayDB", StringComparison.OrdinalIgnoreCase))
    throw new InvalidOperationException("Only SmsGatewayDB development is allowed.");
using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(60));
var token = limit.Token;
if (args is ["--settlement-child"])
{
    await new SqlSettlementPump(connectionString).RunOnceAsync(token);
    return;
}
var processCut = args is ["--process-cut"];
var owner = Guid.NewGuid();
var code = "cancel-fixture-" + Guid.NewGuid().ToString("N");
const string provider = "cancellation-simulator";
var dispatch = new SqlSubmitResultStore(connectionString);
var cancel = new SqlPartCancellation(connectionString);
await using var sql = new SqlConnection(connectionString);
await sql.OpenAsync(token);
await using var seed = new SqlCommand("""
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    BEGIN TRAN;
    INSERT customer.Tenants(Code, DisplayName) VALUES (@code, 'Cancellation test only');
    DECLARE @tenant bigint = SCOPE_IDENTITY();
    INSERT customer.Customers(TenantId, Code) VALUES (@tenant, @code);
    DECLARE @customer bigint = SCOPE_IDENTITY();
    INSERT customer.AdmissionCredit VALUES (@customer, 'IRR', 82);
    INSERT messaging.DispatchOwners VALUES (@customer, @owner, 1);
    DECLARE @now datetime2(3) = SYSUTCDATETIME(), @event uniqueidentifier = NEWID();
    INSERT messaging.Submissions(CustomerId, ReceivedAt) VALUES (@customer, @now);
    DECLARE @submission bigint = SCOPE_IDENTITY();
    INSERT messaging.Messages(SubmissionId, Recipient) VALUES (@submission, '+12025550123');
    DECLARE @message bigint = SCOPE_IDENTITY();
    INSERT messaging.Parts(MessageId, Ordinal, Encoding, Payload)
        SELECT @message, n, 0, 0x41 FROM (VALUES (1),(2),(3),(4),(5),(6)) v(n);
    INSERT customer.SettlementPolicies VALUES (1000000000 + @customer, 'Accepted');
    INSERT messaging.AdmissionReservations (SubmissionId, Currency, UnitPriceMinor, TotalMinor, PolicyVersionId)
        VALUES (@submission, 'IRR', 3, 18, 1000000000 + @customer);
    INSERT integration.OutboxEvents (EventId, SubmissionId, EventType, SchemaVersion, Payload, CreatedAt, PublishedAt)
        VALUES (@event, @submission, 'AdmissionRecorded', 1, 0x7B7D, @now, @now);
    INSERT integration.PublicationConfirmations VALUES (@event, NEWID(), 'cancel-fixture', 0, @now);
    COMMIT;
    SELECT @customer, @submission, Id FROM messaging.Parts WHERE MessageId = @message ORDER BY Ordinal;
    """, sql);
seed.Parameters.Add("@code", SqlDbType.VarChar, 64).Value = code;
seed.Parameters.Add("@owner", SqlDbType.UniqueIdentifier).Value = owner;
var attempts = new List<SendAttempt>();
long customer = 0, submission = 0;
await using (var rows = await seed.ExecuteReaderAsync(token))
{
    while (await rows.ReadAsync(token))
    {
        customer = rows.GetInt64(0);
        submission = rows.GetInt64(1);
        attempts.Add(new SendAttempt(Guid.NewGuid(), rows.GetInt64(2), 1, 1));
    }
}
if (attempts.Count != 6) throw new InvalidOperationException("Incomplete SQL fixture.");
if (args is ["--failover"] or ["--failover-http"])
{
    await ProviderFailoverScenario.RunAsync(connectionString, sql, customer, owner, provider, attempts, token,
        http: args[0] == "--failover-http");
    return;
}

SqlCommand CancelCommand(SqlConnection connection, SendAttempt attempt, Guid op, SqlTransaction? transaction = null)
{
    var command = new SqlCommand("messaging.CancelUnsentPart", connection, transaction) { CommandType = CommandType.StoredProcedure };
    command.Parameters.Add("@Operation", SqlDbType.UniqueIdentifier).Value = op;
    command.Parameters.Add("@Customer", SqlDbType.BigInt).Value = customer;
    command.Parameters.Add("@Part", SqlDbType.BigInt).Value = attempt.PartId;
    return command;
}

SqlCommand DispatchCommand(SqlConnection connection, SendAttempt attempt, bool record, SqlTransaction? transaction = null)
{
    var command = new SqlCommand("messaging.GuardDispatch", connection, transaction) { CommandType = CommandType.StoredProcedure };
    command.Parameters.Add("@Attempt", SqlDbType.UniqueIdentifier).Value = attempt.Id;
    command.Parameters.Add("@Part", SqlDbType.BigInt).Value = attempt.PartId;
    command.Parameters.Add("@Number", SqlDbType.Int).Value = 1;
    command.Parameters.Add("@ProviderId", SqlDbType.BigInt).Value = 1L;
    command.Parameters.Add("@Provider", SqlDbType.VarChar, 128).Value = provider;
    command.Parameters.Add("@Owner", SqlDbType.UniqueIdentifier).Value = owner;
    command.Parameters.Add("@Epoch", SqlDbType.BigInt).Value = 1L;
    command.Parameters.Add("@RecordIntent", SqlDbType.Bit).Value = record;
    return command;
}

async Task RaceAsync(int index, bool cancellationFirst, bool intent, bool blockedCancellation)
{
    var attempt = attempts[index];
    if (intent) await dispatch.ClaimAsync(attempt, 1, provider, owner, token);
    var op = Guid.NewGuid();
    await using var follower = new SqlConnection(connectionString);
    await follower.OpenAsync(token);
    await using var transaction = (SqlTransaction)await sql.BeginTransactionAsync(token);
    await using var first = cancellationFirst
        ? CancelCommand(sql, attempt, op, transaction)
        : DispatchCommand(sql, attempt, intent, transaction);
    var result = await first.ExecuteScalarAsync(token);
    if (cancellationFirst ? result is not (byte)0 : result is not true)
        throw new InvalidOperationException("First transaction did not acquire the intended state.");
    await using var second = cancellationFirst
        ? DispatchCommand(follower, attempt, intent)
        : CancelCommand(follower, attempt, op);
    var pending = second.ExecuteScalarAsync(token);
    await using var check = new SqlCommand("""
        SELECT COUNT(*) FROM sys.dm_exec_requests WHERE session_id = @follower AND blocking_session_id = @@SPID;
        """, sql, transaction);
    check.Parameters.Add("@follower", SqlDbType.Int).Value = follower.ServerProcessId;
    var observed = false;
    for (var poll = 0; poll < 60 && !pending.IsCompleted; poll++)
    {
        if (await check.ExecuteScalarAsync(token) is 1) { observed = true; break; }
        await Task.Delay(25, token);
    }
    if (!observed) throw new InvalidOperationException("SQL did not observe the competing request blocked by the winner.");
    await transaction.CommitAsync(token);
    if (cancellationFirst) await RejectAsync(51086, () => pending);
    else if (await pending is not byte outcome || outcome != (blockedCancellation ? 1 : 0))
        throw new InvalidOperationException("Unexpected cancellation outcome after the dispatch transaction.");
    var replay = await cancel.CancelAsync(customer, attempt.PartId, op, token);
    if (!replay.IsReplay || replay.Outcome != (blockedCancellation
        ? PartCancellationOutcome.CannotProveUnsent : PartCancellationOutcome.Cancelled))
        throw new InvalidOperationException("Cancellation replay changed its outcome.");
    if (!blockedCancellation && (await cancel.CancelAsync(customer, attempt.PartId, Guid.NewGuid(), token)).Outcome
        != PartCancellationOutcome.AlreadyCancelled)
        throw new InvalidOperationException("A fresh operation released the same part twice.");
    await RejectAsync(51088, () => cancel.CancelAsync(customer, attempts[5].PartId, op, token));
}

await RaceAsync(0, cancellationFirst: true, intent: false, blockedCancellation: false);
await RaceAsync(1, cancellationFirst: false, intent: false, blockedCancellation: false);
await RaceAsync(2, cancellationFirst: true, intent: true, blockedCancellation: false);
await RaceAsync(3, cancellationFirst: false, intent: true, blockedCancellation: true);
var ambiguousEvidence = Guid.NewGuid();
var acceptedEvidence = Guid.NewGuid();
await dispatch.RecordResultAsync(attempts[3].Id, new SubmitResult(ambiguousEvidence, AttemptState.Ambiguous,
    null, "simulation-timeout"u8.ToArray()), token);
if ((await cancel.CancelAsync(customer, attempts[3].PartId, Guid.NewGuid(), token)).Outcome
    != PartCancellationOutcome.CannotProveUnsent)
    throw new InvalidOperationException("Ambiguous attempt allowed release.");

foreach (var index in new[] { 4, 5 })
{
    var attempt = attempts[index];
    await dispatch.ClaimAsync(attempt, 1, provider, owner, token);
    await dispatch.RecordIntentAsync(attempt, 1, provider, owner, token);
    var accepted = index == 5;
    await dispatch.RecordResultAsync(attempt.Id, new SubmitResult(accepted ? acceptedEvidence : Guid.NewGuid(),
        accepted ? AttemptState.Accepted : AttemptState.DefinitiveRejected,
        accepted ? code : null, "simulation-result"u8.ToArray()), token);
    if ((await cancel.CancelAsync(customer, attempt.PartId, Guid.NewGuid(), token)).Outcome !=
        (accepted ? PartCancellationOutcome.CannotProveUnsent : PartCancellationOutcome.Cancelled))
        throw new InvalidOperationException("TX10 did not distinguish accepted and definitive rejection.");
}
await RejectAsync(51087, () => cancel.CancelAsync(long.MaxValue, attempts[0].PartId, Guid.NewGuid(), token));
var capture = new SqlPartSettlement(connectionString);
var captureId = acceptedEvidence;
await RejectAsync(51091, () => capture.CaptureAsync(customer, attempts[3].PartId, Guid.NewGuid(), ambiguousEvidence, token));
await RejectAsync(51090, () => capture.CaptureAsync(customer, attempts[0].PartId, Guid.NewGuid(), acceptedEvidence, token));
if (processCut)
    await VerifyProcessCutAsync();
else
{
await using (var follower = new SqlConnection(connectionString))
{
    await follower.OpenAsync(token);
    await using var tx = (SqlTransaction)await sql.BeginTransactionAsync(token);
    await using var first = new SqlCommand("messaging.CaptureAcceptedPart", sql, tx) { CommandType = CommandType.StoredProcedure };
    first.Parameters.Add("@Operation", SqlDbType.UniqueIdentifier).Value = captureId;
    first.Parameters.Add("@Customer", SqlDbType.BigInt).Value = customer;
    first.Parameters.Add("@Part", SqlDbType.BigInt).Value = attempts[5].PartId;
    first.Parameters.Add("@Evidence", SqlDbType.UniqueIdentifier).Value = acceptedEvidence;
    if (await first.ExecuteScalarAsync(token) is not true) throw new InvalidOperationException("Capture did not post.");
    await using var second = CancelCommand(follower, attempts[5], Guid.NewGuid());
    var pending = second.ExecuteScalarAsync(token);
    await using var check = new SqlCommand("SELECT COUNT(*) FROM sys.dm_exec_requests WHERE session_id = @id AND blocking_session_id = @@SPID;", sql, tx);
    check.Parameters.Add("@id", SqlDbType.Int).Value = follower.ServerProcessId;
    var blocked = false;
    for (var poll = 0; poll < 60 && !pending.IsCompleted; poll++)
    {
        if (await check.ExecuteScalarAsync(token) is 1) { blocked = true; break; }
        await Task.Delay(25, token);
    }
    if (!blocked) throw new InvalidOperationException("Cancellation did not wait for capture.");
    await tx.CommitAsync(token);
    if (await pending is not (byte)1) throw new InvalidOperationException("Captured credit was released.");
}
if (await capture.CaptureAsync(customer, attempts[5].PartId, captureId, acceptedEvidence, token))
    throw new InvalidOperationException("Capture replay posted again.");
await RejectAsync(51090, () => capture.CaptureAsync(customer, attempts[5].PartId, Guid.NewGuid(), acceptedEvidence, token));
var pump = new SqlSettlementPump(connectionString);
await using (var job = new SqlCommand("""
    SELECT COUNT(*) FROM customer.SettlementJobs WHERE EvidenceId = @evidence AND CompletedAt IS NULL;
    """, sql))
{
    job.Parameters.Add("@evidence", SqlDbType.UniqueIdentifier).Value = acceptedEvidence;
    job.Parameters.Add("@customer", SqlDbType.BigInt).Value = customer;
    if (await job.ExecuteScalarAsync(token) is not 1)
        throw new InvalidOperationException("The accepted result did not leave a durable pending job.");
    await pump.RunOnceAsync(token);
    if (await job.ExecuteScalarAsync(token) is not 1)
        throw new InvalidOperationException("A disabled policy was processed.");
    job.CommandText = "INSERT customer.AutomaticSettlementPolicies VALUES (1000000000 + @customer);";
    await job.ExecuteNonQueryAsync(token);
    await pump.RunOnceAsync(token);
    job.CommandText = "SELECT COUNT(*) FROM customer.SettlementJobs WHERE EvidenceId = @evidence AND CompletedAt IS NOT NULL;";
    if (await job.ExecuteScalarAsync(token) is not 1)
        throw new InvalidOperationException("Restart did not acknowledge the already-captured job.");
}
}
await using var verify = new SqlCommand("""
    SELECT (SELECT COUNT(*) FROM customer.AdmissionReleasePostings WHERE SubmissionId = @submission),
           (SELECT AvailableMinor FROM customer.AdmissionCredit WHERE CustomerId = @customer),
           (SELECT SUM(AmountMinor) FROM customer.AdmissionReleaseLedger WHERE SubmissionId = @submission),
           (SELECT COUNT(*) FROM customer.AdmissionReleaseLedger WHERE SubmissionId = @submission),
           (SELECT COUNT(*) FROM customer.AdmissionCapturePostings WHERE SubmissionId = @submission AND PolicyVersionId = 1000000000 + @customer),
           (SELECT SUM(AmountMinor) FROM customer.AdmissionCaptureLedger WHERE SubmissionId = @submission),
           (SELECT SUM(AmountMinor) FROM customer.AdmissionCaptureLedger WHERE SubmissionId = @submission AND AccountKind = 'Captured');
    """, sql);
verify.Parameters.Add("@submission", SqlDbType.BigInt).Value = submission;
verify.Parameters.Add("@customer", SqlDbType.BigInt).Value = customer;
await using var proof = await verify.ExecuteReaderAsync(token);
if (!await proof.ReadAsync(token) || proof.GetInt32(0) != 4 || proof.GetInt64(1) != 94
    || proof.GetInt64(2) != 0 || proof.GetInt32(3) != 8 || proof.GetInt32(4) != 1
    || proof.GetInt64(5) != 0 || proof.GetInt64(6) != 3)
    throw new InvalidOperationException("TX10 release count, balance, or ledger mismatch.");
await proof.DisposeAsync();
Console.WriteLine("TX12_FOUR_SQL_RACES_VERIFIED_TX10_FOUR_UNIQUE_BALANCED_RELEASES_AVAILABLE_94");
Console.WriteLine(processCut ? "TX09_OS_PROCESS_KILLED_AFTER_COMMIT_RESTART_ONE_CAPTURE"
    : "TX09_CAPTURE_RELEASE_RACE_REPLAY_AMBIGUOUS_VERIFIED_ONE_BALANCED_CAPTURE");
if (!processCut) await VerifyRefundAsync();

async Task VerifyRefundAsync()
{
    var refund = new SqlPartRefund(connectionString);
    var part = attempts[5].PartId;
    const string reason = "DevelopmentTest";
    var operation = Guid.NewGuid();
    var requester = Guid.NewGuid();
    var approver = Guid.NewGuid();
    await RejectAsync(51094, () => refund.RecordDecisionAsync(customer, part, operation, 1, reason, requester, false, token));
    var processor = new SqlDlrProcessor(connectionString);
    var failed = new DlrReceipt(Guid.NewGuid(), provider, JsonSerializer.SerializeToUtf8Bytes(
        new { externalId = code, providerEventId = code, outcome = "Failed" }), DateTime.UtcNow);
    if (await processor.StoreAndApplyAsync(failed, token) != DlrProcessingState.Linked
        || await processor.StoreAndApplyAsync(failed, token) != DlrProcessingState.Linked
        || await processor.StoreAndApplyAsync(failed with { ReceiptId = Guid.NewGuid() }, token) != DlrProcessingState.Duplicate)
        throw new InvalidOperationException("Failed DLR replay did not preserve its identity.");
    var full = args.Contains("--refund-full", StringComparer.Ordinal);
    await using var check = new SqlCommand("""
        SELECT COUNT(*) FROM customer.RefundReviews WHERE PartId = @part
            AND NOT EXISTS (SELECT 1 FROM customer.AdmissionRefundLedger WHERE PartId = @part);
        """, sql);
    check.Parameters.Add("@customer", SqlDbType.BigInt).Value = customer;
    check.Parameters.Add("@submission", SqlDbType.BigInt).Value = submission;
    check.Parameters.Add("@part", SqlDbType.BigInt).Value = part;
    if (await check.ExecuteScalarAsync(token) is not 1)
        throw new InvalidOperationException("Failed DLR did not leave exactly one review with no refund.");
    check.CommandText = "INSERT customer.RefundPartScopes VALUES (@part, 'Transactional', 1, 1);";
    await check.ExecuteNonQueryAsync(token);
    var rules = new SqlRefundRules(connectionString);
    await rules.PublishAsync(customer, approver, 1000000000 + customer, provider, "Transactional", 1, "Expired",
        10000, 3, DateTime.UtcNow.AddDays(-2), DateTime.UtcNow.AddDays(-1), true, null, token);
    await rules.PublishAsync(customer, approver, 1000000000 + customer, provider, "Transactional", 99, reason,
        10000, 3, DateTime.UtcNow.AddMinutes(-1), DateTime.UtcNow.AddDays(1), true, null, token);
    await RejectAsync(51094, () => refund.RecordDecisionAsync(customer, part, operation, 1, reason, requester, false, token));
    await RejectAsync(51094, () => refund.RecordDecisionAsync(customer, part, operation, 1, "Expired", requester, false, token));
    await rules.PublishAsync(customer, approver, 1000000000 + customer, provider, "Transactional", 1, reason,
        full ? 10000 : 6667, 3, DateTime.UtcNow.AddMinutes(-1), DateTime.UtcNow.AddDays(1), true, null, token);
    await RejectAsync(51094, () => refund.RefundAsync(customer, attempts[3].PartId, operation, 1, reason, token));
    await RejectAsync(51094, () => refund.RecordDecisionAsync(customer, part, operation, 1, "OtherReason", requester, false, token));
    await RejectAsync(51087, () => refund.RefundAsync(long.MaxValue, part, operation, 1, reason, token));
    await RejectAsync(51096, () => SubmitAsync(operation));
    await refund.RecordDecisionAsync(customer, part, operation, 1, reason, requester, false, token);
    await RejectAsync(51096, () => SubmitAsync(operation));
    await RejectAsync(51096, () => refund.RecordDecisionAsync(customer, part, operation, 1, reason, requester, true, token));
    await refund.RecordDecisionAsync(customer, part, operation, 1, reason, approver, true, token);
    await RejectAsync(51096, () => refund.RefundAsync(customer, part, operation, 2, reason, token));
    foreach (var amount in full ? new[] { 4 } : new[] { 4, 3 })
    {
        var excessive = await ApproveAsync(amount);
        await RejectAsync(51095, () => refund.RefundAsync(customer, part, excessive, amount, reason, token));
    }

    var replay = await Task.WhenAll(SubmitAsync(operation), SubmitAsync(operation));
    if (replay.Count(posted => posted) != 1) throw new InvalidOperationException("Duplicate refund posted twice.");
    await RejectAsync(51088, () => refund.RefundAsync(customer, part, operation, 2, reason, token));
    var remaining = full ? 2 : 1;
    var firstRemaining = await ApproveAsync(remaining);
    var secondRemaining = await ApproveAsync(remaining);
    await using (var tx = (SqlTransaction)await sql.BeginTransactionAsync(token))
    {
        await using var rollback = new SqlCommand("messaging.RefundCapturedPart", sql, tx) { CommandType = CommandType.StoredProcedure };
        rollback.Parameters.Add("@Operation", SqlDbType.UniqueIdentifier).Value = firstRemaining;
        rollback.Parameters.Add("@Customer", SqlDbType.BigInt).Value = customer;
        rollback.Parameters.Add("@Part", SqlDbType.BigInt).Value = part;
        rollback.Parameters.Add("@Amount", SqlDbType.BigInt).Value = remaining;
        rollback.Parameters.Add("@Reason", SqlDbType.VarChar, 64).Value = reason;
        if (await rollback.ExecuteScalarAsync(token) is not true) throw new InvalidOperationException("Rollback fixture did not post.");
        await tx.RollbackAsync(token);
    }
    var competing = await Task.WhenAll(TryRemainingAsync(firstRemaining), TryRemainingAsync(secondRemaining));
    if (competing.Count(posted => posted) != 1) throw new InvalidOperationException("Remaining refund was not serialized.");
    check.CommandText = """
        SELECT (SELECT COUNT(*) FROM customer.AdmissionRefundLedger WHERE SubmissionId = @submission),
               (SELECT SUM(AmountMinor) FROM customer.AdmissionRefundLedger WHERE SubmissionId = @submission),
               (SELECT SUM(AmountMinor) FROM customer.AdmissionRefundLedger WHERE SubmissionId = @submission AND AccountKind = 'Available'),
               (SELECT AvailableMinor FROM customer.AdmissionCredit WHERE CustomerId = @customer);
        """;
    await using var evidence = await check.ExecuteReaderAsync(token);
    if (!await evidence.ReadAsync(token) || evidence.GetInt32(0) != 4 || evidence.GetInt64(1) != 0
        || evidence.GetInt64(2) != 1 + remaining || evidence.GetInt64(3) != 95 + remaining)
        throw new InvalidOperationException("Refund ledger and available credit diverged.");
    Console.WriteLine($"TX11_{(full ? "FULL" : "PARTIAL")}_REPLAY_CONCURRENCY_CAP_ROLLBACK_VERIFIED");

    Task<bool> SubmitAsync(Guid id) => refund.RefundAsync(customer, part, id, 1, reason, token);
    async Task<Guid> ApproveAsync(long amount)
    {
        var id = Guid.NewGuid();
        await refund.RecordDecisionAsync(customer, part, id, amount, reason, requester, false, token);
        await refund.RecordDecisionAsync(customer, part, id, amount, reason, approver, true, token);
        return id;
    }

    async Task<bool> TryRemainingAsync(Guid id)
    {
        try { return await refund.RefundAsync(customer, part, id, remaining, reason, token); }
        catch (SqlException error) when (error.Number == 51095) { return false; }
    }
}

async Task VerifyProcessCutAsync()
{
    await using var control = sql.CreateCommand();
    control.Parameters.Add("@customer", SqlDbType.BigInt).Value = customer;
    control.Parameters.Add("@evidence", SqlDbType.UniqueIdentifier).Value = acceptedEvidence;
    control.CommandText = "INSERT customer.AutomaticSettlementPolicies VALUES (1000000000 + @customer);";
    await control.ExecuteNonQueryAsync(token);
    await using var tx = (SqlTransaction)await sql.BeginTransactionAsync(token);
    control.Transaction = tx;
    control.CommandText = """
        SELECT COUNT(*) FROM customer.SettlementJobs WITH (UPDLOCK, HOLDLOCK)
        WHERE EvidenceId = @evidence;
        """;
    if (await control.ExecuteScalarAsync(token) is not 1)
        throw new InvalidOperationException("Expected one durable settlement job.");

    Process StartChild(string application)
    {
        var start = new ProcessStartInfo("dotnet") { UseShellExecute = false, CreateNoWindow = true, RedirectStandardError = true };
        start.ArgumentList.Add(Assembly.GetExecutingAssembly().Location);
        start.ArgumentList.Add("--settlement-child");
        start.Environment["TX02_SQL_CONNECTION"] = new SqlConnectionStringBuilder(connectionString)
        {
            ApplicationName = application
        }.ConnectionString;
        return Process.Start(start) ?? throw new InvalidOperationException("Unable to start settlement process.");
    }

    var childName = $"tx09-crash-{Guid.NewGuid():N}";
    using (var child = StartChild(childName))
    {
        try
        {
            control.Parameters.Add("@application", SqlDbType.NVarChar, 128).Value = childName;
            control.CommandText = """
                SELECT CASE WHEN EXISTS (
                    SELECT 1 FROM customer.AdmissionCapturePostings WHERE EvidenceId = @evidence
                ) AND EXISTS (
                    SELECT 1 FROM customer.SettlementJobs WHERE EvidenceId = @evidence AND CompletedAt IS NULL
                ) AND EXISTS (
                    SELECT 1 FROM sys.dm_exec_requests r JOIN sys.dm_exec_sessions s ON s.session_id = r.session_id
                    WHERE r.blocking_session_id = @@SPID AND s.program_name = @application
                ) THEN 1 ELSE 0 END;
                """;
            var ready = false;
            for (var poll = 0; poll < 150 && !child.HasExited; poll++)
            {
                if (await control.ExecuteScalarAsync(token) is 1) { ready = true; break; }
                await Task.Delay(50, token);
            }
            if (!ready) throw new InvalidOperationException("Did not observe committed capture with the child blocked on queue completion.");
            child.Kill();
            await child.WaitForExitAsync(token);
            // SQL can keep the submitted UPDATE waiting after its client has exited.
            // Cancel that exact orphan before letting the blocker commit.
            await using var reaper = new SqlConnection(connectionString);
            await reaper.OpenAsync(token);
            await using var orphan = new SqlCommand("""
                DECLARE @session int;
                SELECT @session = r.session_id FROM sys.dm_exec_requests r
                JOIN sys.dm_exec_sessions s ON s.session_id = r.session_id
                WHERE r.blocking_session_id = @blocker AND s.program_name = @application AND r.database_id = DB_ID();
                IF @session IS NOT NULL
                BEGIN
                    DECLARE @kill nvarchar(32) = N'KILL ' + CONVERT(nvarchar(10), @session);
                    EXEC (@kill);
                END;
                """, reaper);
            orphan.Parameters.Add("@blocker", SqlDbType.Int).Value = sql.ServerProcessId;
            orphan.Parameters.Add("@application", SqlDbType.NVarChar, 128).Value = childName;
            await orphan.ExecuteNonQueryAsync(token);
            control.CommandText = "SELECT COUNT(*) FROM customer.SettlementJobs WHERE EvidenceId = @evidence AND CompletedAt IS NULL;";
            if (await control.ExecuteScalarAsync(token) is not 1)
                throw new InvalidOperationException("The job was not pending after process termination.");
        }
        finally
        {
            if (!child.HasExited) { child.Kill(); await child.WaitForExitAsync(); }
        }
    }
    await tx.CommitAsync(token);
    control.Transaction = null;
    if (await control.ExecuteScalarAsync(token) is not 1)
        throw new InvalidOperationException("The job completed before restart.");
    using (var restarted = StartChild(childName + "-restart"))
    {
        try
        {
            await restarted.WaitForExitAsync(token);
            if (restarted.ExitCode != 0)
                throw new InvalidOperationException($"Restarted settlement failed ({restarted.ExitCode}): "
                    + await restarted.StandardError.ReadToEndAsync(token));
        }
        finally { if (!restarted.HasExited) restarted.Kill(); }
    }
    control.CommandText = """
        SELECT COUNT(*) FROM customer.SettlementJobs WHERE EvidenceId = @evidence AND CompletedAt IS NOT NULL;
        """;
    if (await control.ExecuteScalarAsync(token) is not 1)
        throw new InvalidOperationException("Recovery did not complete the settlement job.");
}

static async Task RejectAsync(int number, Func<Task> run)
{
    try { await run(); }
    catch (SqlException error) when (error.Number == number) { return; }
    throw new InvalidOperationException($"Expected SQL rejection {number}.");
}
