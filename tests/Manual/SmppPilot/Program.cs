using System.Collections.Concurrent;
using System.Data;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Microsoft.Data.SqlClient;
using RabbitMQ.Stream.Client;

var count = int.TryParse(Environment.GetEnvironmentVariable("SMPP_PILOT_COUNT"), out var requestedCount) ? requestedCount : 10_000;
if (count is < 1 or > 10_000) throw new ArgumentOutOfRangeException(nameof(count));
const int targetTps = 2_000;
const int window = 500;
var connection = Environment.GetEnvironmentVariable("SMPP_PILOT_SQL") ?? throw new InvalidOperationException("SMPP_PILOT_SQL required.");
var sqlSettings = new SqlConnectionStringBuilder(connection);
if (!sqlSettings.DataSource.Equals(@".\MainServer", StringComparison.OrdinalIgnoreCase)
    || !sqlSettings.InitialCatalog.Equals("SmsGatewayDB", StringComparison.OrdinalIgnoreCase))
    throw new InvalidOperationException("Only the local development database is allowed.");
var smppUser = Environment.GetEnvironmentVariable("SMPP_PILOT_USER") ?? throw new InvalidOperationException("SMPP_PILOT_USER required.");
var smppPassword = Environment.GetEnvironmentVariable("SMPP_PILOT_PASSWORD") ?? throw new InvalidOperationException("SMPP_PILOT_PASSWORD required.");
var rabbitUser = Environment.GetEnvironmentVariable("SMPP_PILOT_RABBIT_USER") ?? throw new InvalidOperationException("Rabbit user required.");
var rabbitPassword = Environment.GetEnvironmentVariable("SMPP_PILOT_RABBIT_PASSWORD") ?? throw new InvalidOperationException("Rabbit password required.");
var run = Guid.NewGuid();
var streamName = "smpp-pilot-" + run.ToString("N");
var sql = new PilotSql(connection, run, streamName, count, targetTps);
await sql.InitializeAsync();
Console.WriteLine($"PILOT_SQL_ADMITTED run={run:N} count={count}");
await PublishAsync();
Console.WriteLine($"PILOT_STREAM_CONFIRMED run={run:N} count={count}");
await sql.MarkIntentsAsync();
var submitted = await SendAsync();
await sql.RecordResultsAsync(submitted.Results);
Console.WriteLine($"PILOT_SUBMIT_RESULTS run={run:N} accepted={submitted.Results.Count(r => r.Status == 0)} rejected={submitted.Results.Count(r => r.Status != 0)} unknown={count - submitted.Results.Count} elapsedMs={submitted.Elapsed.TotalMilliseconds:F0} measuredTps={submitted.Results.Count / submitted.Elapsed.TotalSeconds:F1} dlrStored={sql.Receipts}");
await sql.FinishAsync();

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
                    await producer.Send(id, new Message(Encoding.UTF8.GetBytes($"{run:N}:{ordinal}")));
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

async Task<(List<SmppResult> Results, TimeSpan Elapsed)> SendAsync()
{
    using var client = new TcpClient { NoDelay = true };
    await client.ConnectAsync(IPAddress.Parse("192.168.6.42"), 8084).WaitAsync(TimeSpan.FromSeconds(5));
    await using var network = client.GetStream();
    var writerGate = new SemaphoreSlim(1, 1);
    await WriteAsync(Pdu.Bind(smppUser, smppPassword), CancellationToken.None);
    var bind = await Pdu.ReadAsync(network, CancellationToken.None);
    if (bind.Command != 0x80000009 || bind.Status != 0 || bind.Sequence != 1)
        throw new InvalidOperationException($"SMPP bind rejected: 0x{bind.Status:X8}.");
    var pending = new ConcurrentDictionary<uint, TaskCompletionSource<SmppResult>>();
    var results = new ConcurrentBag<SmppResult>();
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
                    await sql.StoreReceiptAsync(frame.Body);
                    await WriteAsync(Pdu.AckDelivery(frame.Sequence), stop.Token);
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
            await WriteAsync(Pdu.Submit(sequence, run, ordinal), stop.Token);
        }
        await Task.WhenAll(tasks).WaitAsync(TimeSpan.FromSeconds(60));
        clock.Stop();
        var accepted = results.Count(r => r.Status == 0);
        var dlrDeadline = DateTime.UtcNow.AddSeconds(30);
        while (sql.Receipts < accepted && DateTime.UtcNow < dlrDeadline && !reader.IsFaulted)
            await Task.Delay(200, stop.Token);
    }
    finally
    {
        stop.Cancel();
        try { await reader; } catch (OperationCanceledException) { }
    }
    return (results.OrderBy(r => r.Ordinal).ToList(), clock.Elapsed);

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
    internal static byte[] Bind(string user, string password)
    {
        using var body = new MemoryStream();
        CString(body, user); CString(body, password); CString(body, "");
        body.WriteByte(0x34); body.WriteByte(0); body.WriteByte(0); CString(body, "");
        return Pack(0x00000009, 1, body.ToArray());
    }

    internal static byte[] Submit(uint sequence, Guid run, int ordinal)
    {
        using var body = new MemoryStream();
        CString(body, "");
        body.WriteByte(5); body.WriteByte(0); CString(body, "SIMTEST");
        body.WriteByte(1); body.WriteByte(1); CString(body, "12025550123");
        body.WriteByte(0); body.WriteByte(0); body.WriteByte(0);
        CString(body, ""); CString(body, "");
        body.WriteByte(1); body.WriteByte(0); body.WriteByte(0); body.WriteByte(0);
        var message = Encoding.ASCII.GetBytes($"PILOT {run:N} {ordinal:D5}");
        body.WriteByte((byte)message.Length); body.Write(message);
        return Pack(0x00000004, sequence, body.ToArray());
    }

    internal static byte[] AckDelivery(uint sequence) => Pack(0x80000005, sequence, [0]);
    internal static byte[] EnquireResponse(uint sequence) => Pack(0x80000015, sequence, []);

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
