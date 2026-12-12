using System.Collections.Concurrent;
using System.Data;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using RabbitMQ.Client;
using RabbitMQ.Stream.Client;
using SmsGateway.Infrastructure;

var migrationMode = args.Length == 1 && args[0] == "--migrate-smpp-test-channels";
var inspectMode = args.Length == 2 && args[0] == "--inspect-run";
var drainMode = args.Length == 2 && args[0] == "--drain";
if (args.Length != 0 && !drainMode && !migrationMode && !inspectMode)
    throw new ArgumentException("Supported commands: --drain <run-id>, --inspect-run <run-id>, --migrate-smpp-test-channels.");
var run = drainMode || inspectMode ? Guid.Parse(args[1])
    : Guid.TryParse(Environment.GetEnvironmentVariable("SMPP_PILOT_RUN_ID"), out var requestedRun) ? requestedRun : Guid.NewGuid();
var count = int.TryParse(Environment.GetEnvironmentVariable("SMPP_PILOT_COUNT"), out var requestedCount) ? requestedCount : 10_000;
if (count is < 1 or > 10_000) throw new ArgumentOutOfRangeException(nameof(count));
var targetTps = int.TryParse(Environment.GetEnvironmentVariable("SMPP_PILOT_TPS"), out var requestedTps) ? requestedTps : 2_000;
if (targetTps is < 1 or > 2_000) throw new ArgumentOutOfRangeException(nameof(targetTps));
const int window = 500;
var connection = Environment.GetEnvironmentVariable("SMPP_PILOT_SQL") ?? throw new InvalidOperationException("SMPP_PILOT_SQL required.");
var sqlSettings = new SqlConnectionStringBuilder(connection);
if (!sqlSettings.DataSource.Equals(@".\MainServer", StringComparison.OrdinalIgnoreCase)
    || !sqlSettings.InitialCatalog.Equals("SmsGatewayDB", StringComparison.OrdinalIgnoreCase))
    throw new InvalidOperationException("Only the local development database is allowed.");
if (migrationMode)
{
    var options = new Microsoft.EntityFrameworkCore.DbContextOptionsBuilder<SmsGateway.Infrastructure.GatewayDbContext>()
        .UseSqlServer(connection).Options;
    await using var context = new SmsGateway.Infrastructure.GatewayDbContext(options);
    const string targetMigration = "20261212005000_SmppTestChannels";
    var pending = (await context.Database.GetPendingMigrationsAsync()).ToArray();
    var unexpected = pending.Where(name => name != targetMigration).ToArray();
    if (unexpected.Length != 0)
        throw new InvalidOperationException("Unexpected pending development migrations; no migration was applied.");
    if (pending.Contains(targetMigration, StringComparer.Ordinal))
        await context.Database.GetService<Microsoft.EntityFrameworkCore.Migrations.IMigrator>()
            .MigrateAsync(targetMigration);
    await using var verify = new SqlConnection(connection);
    await verify.OpenAsync();
    await using var check = new SqlCommand("SELECT CASE WHEN OBJECT_ID('operations.SmppTestChannelVersions','U') IS NULL THEN 0 ELSE 1 END", verify);
    if ((int)(await check.ExecuteScalarAsync() ?? 0) != 1)
        throw new InvalidOperationException("SMPP Test Lab migration verification failed.");
    Console.WriteLine($"SMPP_TEST_CHANNELS_MIGRATION={(pending.Contains(targetMigration, StringComparer.Ordinal) ? "APPLIED" : "ALREADY_APPLIED")} pendingBefore={pending.Length}");
    return;
}
if (inspectMode)
{
    await using var verify = new SqlConnection(connection);
    await verify.OpenAsync();
    await using var exists = new SqlCommand("SELECT CASE WHEN OBJECT_ID('operations.SmppPilotRuns','U') IS NULL OR OBJECT_ID('operations.SmppPilotMessages','U') IS NULL THEN 0 ELSE 1 END", verify);
    if ((int)(await exists.ExecuteScalarAsync() ?? 0) != 1)
    {
        Console.WriteLine($"PILOT_RUN_LOOKUP run={run:N} state=TABLES_MISSING");
        return;
    }
    await using var query = new SqlCommand("""
        SELECT COUNT(*),
          (SELECT COUNT(*) FROM operations.SmppPilotMessages WHERE RunId=@run AND JournalConfirmedAt IS NOT NULL),
          (SELECT COUNT(*) FROM operations.SmppPilotMessages WHERE RunId=@run AND SubmitStatus=0),
          (SELECT COUNT(*) FROM operations.SmppPilotMessages WHERE RunId=@run AND SubmitStatus IS NULL),
          (SELECT COUNT(*) FROM operations.SmppPilotReceipts WHERE RunId=@run)
        FROM operations.SmppPilotMessages WHERE RunId=@run;
        """, verify);
    query.Parameters.Add("@run", SqlDbType.UniqueIdentifier).Value = run;
    await using var result = await query.ExecuteReaderAsync();
    if (!await result.ReadAsync() || result.GetInt32(0) == 0)
        Console.WriteLine($"PILOT_RUN_LOOKUP run={run:N} state=NOT_FOUND");
    else
        Console.WriteLine($"PILOT_RUN_LOOKUP run={run:N} state=FOUND rows={result.GetInt32(0)} streamConfirmed={result.GetInt32(1)} accepted={result.GetInt32(2)} unknown={result.GetInt32(3)} receipts={result.GetInt32(4)}");
    return;
}
var smppUser = Environment.GetEnvironmentVariable("SMPP_PILOT_USER") ?? throw new InvalidOperationException("SMPP_PILOT_USER required.");
var smppPassword = Environment.GetEnvironmentVariable("SMPP_PILOT_PASSWORD") ?? throw new InvalidOperationException("SMPP_PILOT_PASSWORD required.");
var rabbitUser = Environment.GetEnvironmentVariable("SMPP_PILOT_RABBIT_USER") ?? throw new InvalidOperationException("Rabbit user required.");
var rabbitPassword = Environment.GetEnvironmentVariable("SMPP_PILOT_RABBIT_PASSWORD") ?? throw new InvalidOperationException("Rabbit password required.");
var simulatorHost = Environment.GetEnvironmentVariable("SMPP_PILOT_HOST") ?? "192.168.6.42";
if (!IPAddress.TryParse(simulatorHost, out var simulatorAddress) || !simulatorAddress.Equals(IPAddress.Parse("192.168.6.42")))
    throw new InvalidOperationException("This isolated SMPP pilot only accepts the configured simulator IP.");
var simulatorPort = int.TryParse(Environment.GetEnvironmentVariable("SMPP_PILOT_PORT"), out var requestedPort) ? requestedPort : 8084;
if (simulatorPort != 8084) throw new InvalidOperationException("This isolated SMPP pilot only accepts the configured simulator port.");
var providerAccount = "smpp-simulator-192-168-6-42-8084";
var messageText = Environment.GetEnvironmentVariable("SMPP_PILOT_TEXT") ?? "SYNTHETIC TEST";
if (messageText.Length is < 1 or > 120 || messageText.Any(c => c is < ' ' or > '~'))
    throw new InvalidOperationException("Pilot text must contain 1-120 printable ASCII characters.");
var drainBindMode = Environment.GetEnvironmentVariable("SMPP_PILOT_BIND_MODE") ?? "transceiver";
if (drainBindMode is not ("receiver" or "transceiver"))
    throw new InvalidOperationException("SMPP_PILOT_BIND_MODE must be receiver or transceiver.");
Guid? channelId = Guid.TryParse(Environment.GetEnvironmentVariable("SMPP_PILOT_CHANNEL_ID"), out var parsedChannel) ? parsedChannel : null;
int? channelVersion = int.TryParse(Environment.GetEnvironmentVariable("SMPP_PILOT_CHANNEL_VERSION"), out var parsedVersion) ? parsedVersion : null;
var (storedStream, storedCount, storedTps) = drainMode ? await PilotSql.ReadRunAsync(connection, run) : ("", count, targetTps);
if (drainMode) { count = storedCount; targetTps = storedTps; }
var recipients = drainMode ? Array.Empty<string>() : ReadRecipients(count);
var streamName = drainMode ? storedStream : "smpp-pilot-" + run.ToString("N");
var sql = new PilotSql(connection, run, streamName, count, targetTps, messageText, channelId, channelVersion);
if (drainMode)
{
    await sql.EnsureDrainSchemaAsync();
    var pending = await sql.ReadAcceptedWithoutDlrAsync();
    var providerIds = await sql.ReadProviderMessageIdsAsync();
    Console.WriteLine($"PILOT_DLR_DRAIN_START run={run:N} pendingAccepted={pending} targetTps={storedTps}");
    var drain = await DrainDlrAsync(pending, drainBindMode, providerIds.Accepted, providerIds.Pending);
    await sql.RecordDlrDrainAsync(drain.QueueName, drain.Received, drain.Stored, drain.BindMode,
        drain.BindResponseCommand, drain.BindStatus, drain.EnquireSent, drain.EnquireResponses,
        drain.DurationMs, drain.EndReason);
    await sql.FinishAsync();
    Console.WriteLine($"PILOT_DLR_DRAIN_RESULT run={run:N} bindMode={drain.BindMode} bindResponseCommand={FormatCommand(drain.BindResponseCommand)} bindStatus={FormatStatus(drain.BindStatus)} enquireSent={drain.EnquireSent} enquireResponses={drain.EnquireResponses} received={drain.Received} stored={drain.Stored} uniquePendingAfter={await sql.ReadAcceptedWithoutDlrAsync()} durationMs={drain.DurationMs} endReason={drain.EndReason} queue={drain.QueueName}");
    return;
}
await sql.InitializeAsync(recipients);
await sql.EnsureDrainSchemaAsync();
Console.WriteLine($"PILOT_SQL_ADMITTED run={run:N} count={count}");
await PublishAsync();
Console.WriteLine($"PILOT_STREAM_CONFIRMED run={run:N} count={count}");
await sql.MarkIntentsAsync();
var submitted = await SendAsync();
await sql.RecordResultsAsync(submitted.Results);
    await sql.RecordDlrDrainAsync(submitted.QueueName, submitted.DlrReceived, submitted.DlrStored,
        "transceiver", 0x80000009, 0, 0, 0, (long)submitted.Elapsed.TotalMilliseconds, "submit_complete");
Console.WriteLine($"PILOT_SUBMIT_RESULTS run={run:N} accepted={submitted.Results.Count(r => r.Status == 0)} rejected={submitted.Results.Count(r => r.Status != 0)} unknown={count - submitted.Results.Count} elapsedMs={submitted.Elapsed.TotalMilliseconds:F0} measuredTps={submitted.Results.Count / submitted.Elapsed.TotalSeconds:F1} dlrReceived={submitted.DlrReceived} dlrStored={submitted.DlrStored}");
await sql.FinishAsync();

string[] ReadRecipients(int requested)
{
    var workbook = Environment.GetEnvironmentVariable("SMPP_PILOT_WORKBOOK_PATH");
    if (string.IsNullOrWhiteSpace(workbook)) return Enumerable.Repeat("12025550123", requested).ToArray();
    if (requested != 10) throw new InvalidOperationException("Workbook pilot is restricted to exactly 10 recipients.");
    return XlsxMobileNumberReader.ReadFirst(workbook, requested).ToArray();
}

async Task<(string QueueName, int Received, int Stored, string BindMode, uint? BindResponseCommand,
    uint? BindStatus, int EnquireSent, int EnquireResponses, long DurationMs, string EndReason)>
    DrainDlrAsync(int pendingAccepted, string bindMode, IReadOnlySet<string> acceptedProviderIds,
        IReadOnlySet<string> pendingProviderIds)
{
    var (broker, ingress, queueName) = await OpenDlrQueueAsync();
    await using var brokerScope = broker;
    await using var ingressScope = ingress;
    var clock = Stopwatch.StartNew();
    var received = 0;
    var stored = 0;
    var enquireSent = 0;
    var enquireResponses = 0;
    uint? bindResponseCommand = null;
    uint? bindStatus = null;
    var correlatedPendingIds = new HashSet<string>(StringComparer.Ordinal);
    var endReason = pendingAccepted > 0 ? "not_started" : "no_pending";
    if (pendingAccepted > 0)
    {
        var bound = false;
        try
        {
            using var client = new TcpClient { NoDelay = true };
            await client.ConnectAsync(simulatorAddress, simulatorPort).WaitAsync(TimeSpan.FromSeconds(5));
            await using var network = client.GetStream();
            var requestedCommand = bindMode == "receiver" ? 0x00000001u : 0x00000009u;
            await network.WriteAsync(Pdu.Bind(smppUser, smppPassword, bindMode));
            var bind = await Pdu.ReadAsync(network, CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(10));
            bindResponseCommand = bind.Command;
            bindStatus = bind.Status;
            bound = bind.Sequence == 1 && bind.Command == (requestedCommand | 0x80000000) && bind.Status == 0;
            endReason = bound ? "idle_timeout" : "bind_rejected";

            if (bound)
            {
                using var stop = new CancellationTokenSource(TimeSpan.FromMinutes(10));
                var started = DateTime.UtcNow;
                var lastDelivery = DateTime.UtcNow;
                uint enquireSequence = 0xFFFFFE00;
                var next = Pdu.ReadAsync(network, stop.Token);
                while (DateTime.UtcNow - started < TimeSpan.FromMinutes(10)
                    && DateTime.UtcNow - lastDelivery < TimeSpan.FromSeconds(60))
                {
                    var winner = await Task.WhenAny(next, Task.Delay(TimeSpan.FromSeconds(5), stop.Token));
                    if (winner != next)
                    {
                        await network.WriteAsync(Pdu.Enquire(enquireSequence++), stop.Token);
                        enquireSent++;
                        continue;
                    }
                    var frame = await next;
                    next = Pdu.ReadAsync(network, stop.Token);
                    if (frame.Command == 0x00000005)
                    {
                        var decoded = Encoding.ASCII.GetString(frame.Body);
                        var providerIdMatch = System.Text.RegularExpressions.Regex.Match(decoded, @"id:([^\s\0]+)");
                        if (!providerIdMatch.Success || !acceptedProviderIds.Contains(providerIdMatch.Groups[1].Value))
                        {
                            endReason = "unmatched_provider_id";
                            break;
                        }
                        var receiptId = CreateReceiptId(frame.Body);
                        await ingress.AcceptAsync(new DlrReceipt(receiptId, providerAccount, frame.Body, DateTime.UtcNow), stop.Token);
                        stored += await sql.StoreReceiptBatchAsync([frame.Body]);
                        await network.WriteAsync(Pdu.AckDelivery(frame.Sequence), stop.Token);
                        received++;
                        lastDelivery = DateTime.UtcNow;
                        var providerId = providerIdMatch.Groups[1].Value;
                        if (pendingProviderIds.Contains(providerId)) correlatedPendingIds.Add(providerId);
                        if (correlatedPendingIds.Count >= pendingAccepted)
                        {
                            endReason = "pending_ids_received";
                            break;
                        }
                    }
                    else if (frame.Command == 0x00000015)
                        await network.WriteAsync(Pdu.EnquireResponse(frame.Sequence), stop.Token);
                    else if (frame.Command == 0x80000015)
                    {
                        if (frame.Status == 0) enquireResponses++;
                        else { endReason = "enquire_rejected"; break; }
                    }
                    else if (frame.Command == 0x00000006)
                    {
                        await network.WriteAsync(Pdu.UnbindResponse(frame.Sequence), stop.Token);
                        endReason = "server_unbound";
                        break;
                    }
                    else
                    {
                        endReason = $"unexpected_{frame.Command:X8}";
                        break;
                    }
                }
                if (endReason == "idle_timeout" && DateTime.UtcNow - started >= TimeSpan.FromMinutes(10))
                    endReason = "absolute_timeout";
                else if (endReason == "idle_timeout" && received > 0)
                    endReason = "delivery_idle_timeout";
                try { await network.WriteAsync(Pdu.Unbind(0xFFFFFDFF), CancellationToken.None); }
                catch (Exception error) when (error is IOException or OperationCanceledException or TimeoutException) { }
            }
        }
        catch (Exception error) when (error is IOException or SocketException or OperationCanceledException
            or TimeoutException or InvalidDataException or RabbitMQ.Client.Exceptions.RabbitMQClientException)
        { endReason = "error_" + error.GetType().Name; }
        finally { if (bound && endReason == "not_started") endReason = "session_ended"; }
    }

    stored += await PersistQueuedDlrsAsync(broker, queueName);
    clock.Stop();
    return (queueName, received, stored, bindMode, bindResponseCommand, bindStatus,
        enquireSent, enquireResponses, (long)clock.Elapsed.TotalMilliseconds, endReason);
}

async Task<(IConnection Broker, QuorumDlrIngress Ingress, string QueueName)> OpenDlrQueueAsync()
{
    var queueName = "smpp-pilot-dlr-" + run.ToString("N");
    var factory = new ConnectionFactory
    {
        HostName = "127.0.0.1", Port = 15673, VirtualHost = "/",
        UserName = rabbitUser, Password = rabbitPassword, AutomaticRecoveryEnabled = false
    };
    var broker = await factory.CreateConnectionAsync();
    try
    {
        await using var setup = await broker.CreateChannelAsync();
        await setup.QueueDeclareAsync(queueName, durable: true, exclusive: false, autoDelete: false,
            arguments: new Dictionary<string, object?> { ["x-queue-type"] = "quorum", ["x-delivery-limit"] = -1 });
        var ingress = await QuorumDlrIngress.OpenAsync(broker, queueName, CancellationToken.None);
        return (broker, ingress, queueName);
    }
    catch
    {
        await broker.DisposeAsync();
        throw;
    }
}

Guid CreateReceiptId(byte[] payload)
{
    var identity = new byte[16 + payload.Length];
    run.TryWriteBytes(identity);
    payload.CopyTo(identity, 16);
    return new Guid(System.Security.Cryptography.SHA256.HashData(identity).AsSpan(0, 16));
}

string FormatCommand(uint? command) => command is { } value ? $"0x{value:X8}" : "none";
string FormatStatus(uint? status) => status is { } value ? $"0x{value:X8}" : "none";

async Task<int> PersistQueuedDlrsAsync(IConnection broker, string queueName)
{
    var stored = 0;
    await using var consumer = await broker.CreateChannelAsync();
    await consumer.BasicQosAsync(0, 250, global: false);
    while (true)
    {
        var batch = new List<BasicGetResult>(250);
        for (var index = 0; index < 250; index++)
        {
            var item = await consumer.BasicGetAsync(queueName, autoAck: false);
            if (item is null) break;
            batch.Add(item);
        }
        if (batch.Count == 0) break;
        try
        {
            var payloads = new List<byte[]>(batch.Count);
            foreach (var item in batch)
            {
                var receipt = System.Text.Json.JsonSerializer.Deserialize<DlrReceipt>(item.Body.Span)
                    ?? throw new InvalidDataException("Empty durable DLR envelope.");
                if (item.BasicProperties.MessageId != receipt.ReceiptId.ToString("N")
                    || receipt.ProviderAccount != providerAccount)
                    throw new InvalidDataException("SMPP DLR envelope identity mismatch.");
                payloads.Add(receipt.RawPayload);
            }
            stored += await sql.StoreReceiptBatchAsync(payloads);
            foreach (var item in batch) await consumer.BasicAckAsync(item.DeliveryTag, multiple: false);
        }
        catch
        {
            await consumer.BasicNackAsync(batch[^1].DeliveryTag, multiple: true, requeue: true);
            throw;
        }
    }
    return stored;
}

async Task PublishAsync()
{
    var endpoint = new IPEndPoint(IPAddress.Loopback, 15552);
    var system = await StreamSystem.Create(new StreamSystemConfig { Endpoints = [endpoint], UserName = rabbitUser,
        Password = rabbitPassword, AddressResolver = new AddressResolver(endpoint) });
    try
    {
        await system.CreateStream(new StreamSpec(streamName));
        var pending = new ConcurrentDictionary<ulong, TaskCompletionSource<Confirmation>>();
        var producer = await system.CreateRawProducer(new RawProducerConfig(streamName)
        {
            Reference = streamName,
            ConfirmHandler = confirmation =>
            {
                if (pending.TryRemove(confirmation.PublishingId, out var waiter)) waiter.TrySetResult(confirmation);
            }
        });
        try
        {
            for (var start = 1; start <= count; start += 250)
            {
                var end = Math.Min(start + 249, count);
                var waits = new List<Task<Confirmation>>(end - start + 1);
                for (var ordinal = start; ordinal <= end; ordinal++)
                {
                    var id = (ulong)ordinal;
                    var waiter = new TaskCompletionSource<Confirmation>(TaskCreationOptions.RunContinuationsAsynchronously);
                    if (!pending.TryAdd(id, waiter)) throw new InvalidOperationException("Duplicate publishing ID.");
                    waits.Add(waiter.Task);
                    var message = new
                    {
                        runId = run,
                        ordinal,
                        channel = providerAccount,
                        recipient = recipients[ordinal - 1],
                        text = $"{messageText} {run:N} {ordinal:D5}"
                    };
                    await producer.Send(id, new Message(System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(message)));
                }
                var confirms = await Task.WhenAll(waits).WaitAsync(TimeSpan.FromSeconds(30));
                if (confirms.Any(c => c.Code != ResponseCode.Ok)) throw new InvalidOperationException("Stream publication unconfirmed.");
                await sql.MarkPublishedAsync(start, end);
            }
        }
        finally { await producer.Close(); }
    }
    finally { await system.Close(); }
}

async Task<(List<SmppResult> Results, TimeSpan Elapsed, string QueueName, int DlrReceived, int DlrStored)> SendAsync()
{
    var (broker, ingress, queueName) = await OpenDlrQueueAsync();
    await using var brokerScope = broker;
    await using var ingressScope = ingress;
    using var client = new TcpClient { NoDelay = true };
    await client.ConnectAsync(simulatorAddress, simulatorPort).WaitAsync(TimeSpan.FromSeconds(5));
    await using var network = client.GetStream();
    var writerGate = new SemaphoreSlim(1, 1);
    await WriteAsync(Pdu.Bind(smppUser, smppPassword, "transceiver"), CancellationToken.None);
    var bind = await Pdu.ReadAsync(network, CancellationToken.None);
    if (bind.Command != 0x80000009 || bind.Status != 0 || bind.Sequence != 1)
        throw new InvalidOperationException($"SMPP bind rejected: 0x{bind.Status:X8}.");
    var pending = new ConcurrentDictionary<uint, TaskCompletionSource<SmppResult>>();
    var results = new ConcurrentBag<SmppResult>();
    var dlrReceived = 0;
    using var stop = new CancellationTokenSource(TimeSpan.FromMinutes(3));
    var slots = new SemaphoreSlim(window, window);
    var reader = ReadLoopAsync();
    async Task ReadLoopAsync()
    {
        try
        {
            while (!stop.IsCancellationRequested)
            {
                var frame = await Pdu.ReadAsync(network, stop.Token);
                if (frame.Command == 0x80000004)
                {
                    if (pending.TryRemove(frame.Sequence, out var waiter))
                    {
                        var id = frame.Status == 0 ? Pdu.CString(frame.Body) : null;
                        var result = new SmppResult((int)frame.Sequence - 1, frame.Status, id);
                        results.Add(result);
                        waiter.TrySetResult(result);
                        slots.Release();
                    }
                }
                else if (frame.Command == 0x00000005)
                {
                    await ingress.AcceptAsync(new DlrReceipt(CreateReceiptId(frame.Body),
                        providerAccount, frame.Body, DateTime.UtcNow), stop.Token);
                    await WriteAsync(Pdu.AckDelivery(frame.Sequence), stop.Token);
                    Interlocked.Increment(ref dlrReceived);
                }
                else if (frame.Command == 0x00000015)
                    await WriteAsync(Pdu.EnquireResponse(frame.Sequence), stop.Token);
                else if (frame.Command == 0x80000015) { }
                else throw new InvalidDataException($"Unexpected SMPP command 0x{frame.Command:X8}.");
            }
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested) { }
        catch (Exception error)
        {
            stop.Cancel();
            foreach (var waiter in pending.Values) waiter.TrySetException(error);
            throw;
        }
    }
    var clock = Stopwatch.StartNew();
    var startedTicks = Stopwatch.GetTimestamp();
    var tasks = new List<Task<SmppResult>>(count);
    try
    {
        for (var ordinal = 1; ordinal <= count; ordinal++)
        {
            var due = (ordinal - 1) * (double)Stopwatch.Frequency / targetTps;
            var ticks = Stopwatch.GetTimestamp() - startedTicks;
            if (ticks < due) await Task.Delay(TimeSpan.FromSeconds((due - ticks) / Stopwatch.Frequency), stop.Token);
            await slots.WaitAsync(stop.Token);
            var sequence = (uint)ordinal + 1;
            var waiter = new TaskCompletionSource<SmppResult>(TaskCreationOptions.RunContinuationsAsynchronously);
            if (!pending.TryAdd(sequence, waiter)) throw new InvalidOperationException("Duplicate SMPP sequence.");
            tasks.Add(waiter.Task);
            await WriteAsync(Pdu.Submit(sequence, run, ordinal, recipients[ordinal - 1], messageText), stop.Token);
        }
        await Task.WhenAll(tasks).WaitAsync(TimeSpan.FromSeconds(60));
        clock.Stop();
        var accepted = results.Count(r => r.Status == 0);
        var dlrDeadline = DateTime.UtcNow.AddSeconds(30);
        while (Volatile.Read(ref dlrReceived) < accepted && DateTime.UtcNow < dlrDeadline && !reader.IsFaulted)
            await Task.Delay(200, stop.Token);
    }
    finally
    {
        stop.Cancel();
        try { await reader; } catch (OperationCanceledException) { }
    }
    await network.WriteAsync(Pdu.Unbind(0xFFFFFDFF), CancellationToken.None);
    var dlrStored = await PersistQueuedDlrsAsync(broker, queueName);
    return (results.OrderBy(r => r.Ordinal).ToList(), clock.Elapsed, queueName, dlrReceived, dlrStored);

    async Task WriteAsync(byte[] bytes, CancellationToken token)
    {
        await writerGate.WaitAsync(token);
        try { await network.WriteAsync(bytes, token); }
        finally { writerGate.Release(); }
    }
}

internal sealed record SmppResult(int Ordinal, uint Status, string? ProviderId);

internal sealed record Frame(uint Command, uint Status, uint Sequence, byte[] Body);

internal static class Pdu
{
    internal static byte[] Bind(string user, string password, string mode)
    {
        using var body = new MemoryStream();
        CString(body, user); CString(body, password); CString(body, "");
        body.WriteByte(0x34); body.WriteByte(0); body.WriteByte(0); CString(body, "");
        var command = mode switch
        {
            "receiver" => 0x00000001u,
            "transceiver" => 0x00000009u,
            _ => throw new ArgumentOutOfRangeException(nameof(mode))
        };
        return Pack(command, 1, body.ToArray());
    }

    internal static byte[] Submit(uint sequence, Guid run, int ordinal, string recipient, string text)
    {
        using var body = new MemoryStream();
        CString(body, "");
        body.WriteByte(5); body.WriteByte(0); CString(body, "SIMTEST");
        var international = recipient.StartsWith('+');
        body.WriteByte(international ? (byte)1 : (byte)0); body.WriteByte(1);
        CString(body, international ? recipient[1..] : recipient);
        body.WriteByte(0); body.WriteByte(0); body.WriteByte(0);
        CString(body, ""); CString(body, "");
        body.WriteByte(1); body.WriteByte(0); body.WriteByte(0); body.WriteByte(0);
        var message = Encoding.ASCII.GetBytes($"{text} {run:N} {ordinal:D5}");
        body.WriteByte((byte)message.Length); body.Write(message);
        return Pack(0x00000004, sequence, body.ToArray());
    }

    internal static byte[] AckDelivery(uint sequence) => Pack(0x80000005, sequence, [0]);
    internal static byte[] EnquireResponse(uint sequence) => Pack(0x80000015, sequence, []);
    internal static byte[] Enquire(uint sequence) => Pack(0x00000015, sequence, []);
    internal static byte[] Unbind(uint sequence) => Pack(0x00000006, sequence, []);
    internal static byte[] UnbindResponse(uint sequence) => Pack(0x80000006, sequence, []);

    private static byte[] Pack(uint command, uint sequence, byte[] body)
    {
        var bytes = new byte[16 + body.Length];
        Put(bytes, 0, (uint)bytes.Length); Put(bytes, 4, command); Put(bytes, 12, sequence);
        body.CopyTo(bytes, 16);
        return bytes;
    }

    private static void Put(byte[] bytes, int offset, uint value)
    {
        bytes[offset] = (byte)(value >> 24); bytes[offset + 1] = (byte)(value >> 16);
        bytes[offset + 2] = (byte)(value >> 8); bytes[offset + 3] = (byte)value;
    }

    private static uint Get(byte[] bytes, int offset) =>
        ((uint)bytes[offset] << 24) | ((uint)bytes[offset + 1] << 16) | ((uint)bytes[offset + 2] << 8) | bytes[offset + 3];

    private static void CString(Stream stream, string value)
    {
        var bytes = Encoding.ASCII.GetBytes(value);
        if (bytes.Contains((byte)0)) throw new InvalidDataException("Invalid SMPP C string.");
        stream.Write(bytes); stream.WriteByte(0);
    }

    internal static string CString(byte[] bytes) => Encoding.ASCII.GetString(bytes, 0, Array.IndexOf(bytes, (byte)0) is var i and >= 0 ? i : bytes.Length);

    internal static async Task<Frame> ReadAsync(Stream stream, CancellationToken token)
    {
        var header = new byte[16];
        await stream.ReadExactlyAsync(header, token);
        var length = Get(header, 0);
        if (length is < 16 or > 16_384) throw new InvalidDataException("Invalid SMPP frame length.");
        var body = new byte[checked((int)length - 16)];
        await stream.ReadExactlyAsync(body, token);
        return new Frame(Get(header, 4), Get(header, 8), Get(header, 12), body);
    }
}
