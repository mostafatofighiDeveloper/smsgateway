using System.Net;
using System.Text;
using RabbitMQ.Stream.Client;

if (args is ["--submission-report"])
{
    var connection = Environment.GetEnvironmentVariable("TX02_SQL_CONNECTION")
        ?? throw new InvalidOperationException("TX02_SQL_CONNECTION is required.");
    await using var db = new Microsoft.Data.SqlClient.SqlConnection(connection);
    await db.OpenAsync();
    await using var query = new Microsoft.Data.SqlClient.SqlCommand("""
        SELECT TOP (1) s.CustomerId, s.Id, COUNT_BIG(p.Id)
        FROM messaging.Submissions s JOIN messaging.Messages m ON m.SubmissionId = s.Id
        JOIN messaging.Parts p ON p.MessageId = m.Id
        GROUP BY s.CustomerId, s.Id ORDER BY s.Id DESC;
        """, db);
    await using var row = await query.ExecuteReaderAsync();
    if (!await row.ReadAsync()) throw new InvalidOperationException("No development admission fixture exists.");
    var reports = new SmsGateway.Infrastructure.SqlSubmissionReport(connection);
    var report = await reports.ReadAsync(row.GetInt64(0), row.GetInt64(1), default);
    if (report is null || report.TotalParts != row.GetInt64(2)
        || report.DeliveredParts + report.FailedParts + report.PendingDeliveryParts != report.TotalParts
        || await reports.ReadAsync(long.MaxValue, row.GetInt64(1), default) is not null)
        throw new InvalidOperationException("The report count or customer scope is invalid.");
    Console.WriteLine("SUBMISSION_REPORT_SQL_COUNTS_AND_CROSS_CUSTOMER_REJECTION_PASSED");
    return;
}

if (args is ["--sql-admission-routing"])
{
    await AdmissionRoutingTest.RunAsync();
    return;
}

const ulong eventId = 1;
const ulong markerId = 2;
const string producerName = "tx02-cut";
const string payload = "tx02-test-event";
const string marker = "tx02-end-of-test";
var endpoint = new IPEndPoint(IPAddress.Loopback, 5552);
var stream = "smsgateway-tx02-cut-" + Guid.NewGuid().ToString("N");
var user = Environment.GetEnvironmentVariable("TX02_RABBIT_USER")
    ?? throw new InvalidOperationException("TX02_RABBIT_USER is required.");
var password = Environment.GetEnvironmentVariable("TX02_RABBIT_PASSWORD")
    ?? throw new InvalidOperationException("TX02_RABBIT_PASSWORD is required.");
var timeout = TimeSpan.FromSeconds(15);
var directConfig = new StreamSystemConfig { Endpoints = [endpoint], UserName = user, Password = password };
if (args is ["--sql-stream-rotation"] or ["--sql-stream-rotation-load"] or ["--sql-stream-rotation-load-short"]
    or ["--tx14-preflight"] or ["--tx14-destination"] or ["--tx14-dirty-tail"] or ["--tx14-second-transfer"]
    or ["--tx14-legacy-history"] or ["--tx14-physical-budget"] or ["--tx14-byte-retention"] or ["--tx14-byte-disk"]
    or ["--tx14-byte-operational"])
{
    int? replayAllowance = args[0] switch
    {
        "--sql-stream-rotation-load" => 3,
        "--sql-stream-rotation-load-short" => 2,
        _ => null
    };
    await StreamRotationTest.RunAsync(directConfig, endpoint, timeout, replayAllowance,
        args[0].StartsWith("--tx14", StringComparison.Ordinal),
        args[0] is "--tx14-destination" or "--tx14-dirty-tail" or "--tx14-second-transfer" or "--tx14-legacy-history"
            or "--tx14-physical-budget" or "--tx14-byte-retention" or "--tx14-byte-disk" or "--tx14-byte-operational",
        args[0] == "--tx14-dirty-tail", args[0] == "--tx14-second-transfer", args[0] == "--tx14-legacy-history",
        args[0] == "--tx14-physical-budget",
        args[0] is "--tx14-byte-retention" or "--tx14-byte-disk" or "--tx14-byte-operational" ? args[0] : null);
    return;
}

if (args is ["--shared-stream-offset"])
{
    await SharedStreamOffsetTest.RunAsync(directConfig, stream, timeout);
    return;
}

if (args is [var mode])
{
    var scenario = mode switch
    {
        "--sql-ownership" => SqlOwnershipScenario.WithoutBrokerFence,
        "--sql-ownership-fenced" => SqlOwnershipScenario.Fenced,
        "--sql-ownership-interrupted" => SqlOwnershipScenario.Interrupted,
        "--sql-ownership-reconcile" => SqlOwnershipScenario.Reconcile,
        "--sql-operational-relay" => SqlOwnershipScenario.Relay,
        "--sql-operational-relay-sql-cut" => SqlOwnershipScenario.RelaySqlCut,
        "--sql-operational-relay-session-kill" => SqlOwnershipScenario.RelaySessionKill,
        "--sql-operational-relay-post-commit-kill" => SqlOwnershipScenario.RelayPostCommitKill,
        _ => throw new ArgumentException("Unknown TX02 scenario.")
    };
    await SqlOwnershipTest.RunAsync(directConfig, endpoint, timeout, scenario);
    return;
}

if (args.Length != 0)
    throw new ArgumentException("Expected at most one TX02 scenario.");

var direct = await StreamSystem.Create(directConfig);
try
{
    await direct.CreateStream(new StreamSpec(stream));
    try
    {
        await using (var relay = new ConfirmationCutRelay(endpoint))
        {
            var original = await StreamSystem.Create(directConfig with
            {
                Endpoints = [relay.Endpoint],
                AddressResolver = new AddressResolver(relay.Endpoint)
            });
            try
            {
                var delivered = new TaskCompletionSource<Confirmation>(TaskCreationOptions.RunContinuationsAsynchronously);
                var disconnected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var producer = await original.CreateRawProducer(new RawProducerConfig(stream)
                {
                    Reference = producerName,
                    ConfirmHandler = result => delivered.TrySetResult(result),
                    ConnectionClosedHandler = _ =>
                    {
                        disconnected.TrySetResult();
                        return Task.CompletedTask;
                    }
                });
                try
                {
                    await producer.Send(eventId, Encode(payload));
                    await relay.Cut.WaitAsync(timeout);
                    await disconnected.Task.WaitAsync(timeout);
                    if (delivered.Task.IsCompleted)
                        throw new InvalidOperationException("The first producer received a result before disconnecting.");
                    Console.WriteLine("BROKER_CONFIRM_INTERCEPTED_TCP_RESET_CLIENT_DISCONNECTED");
                }
                finally { await producer.Close(); }
            }
            finally { await original.Close(); }
        }

        var replay = new TaskCompletionSource<Confirmation>(TaskCreationOptions.RunContinuationsAsynchronously);
        var end = new TaskCompletionSource<Confirmation>(TaskCreationOptions.RunContinuationsAsynchronously);
        var recovery = await direct.CreateRawProducer(new RawProducerConfig(stream)
        {
            Reference = producerName,
            ConfirmHandler = result =>
            {
                if (result.PublishingId == eventId) replay.TrySetResult(result);
                if (result.PublishingId == markerId) end.TrySetResult(result);
            }
        });
        try
        {
            if (await recovery.GetLastPublishingId() != eventId)
                throw new InvalidOperationException("The broker did not retain the first publishing ID.");
            await recovery.Send(eventId, Encode(payload));
            await RequireConfirmationAsync(replay.Task);
            await recovery.Send(markerId, Encode(marker));
            await RequireConfirmationAsync(end.Task);
        }
        finally { await recovery.Close(); }

        await StreamReplayCheck.RequireSingleCopyAsync(direct, stream, payload, marker, timeout);
        Console.WriteLine("REPLAY_CONFIRMED_SINGLE_COPY_VERIFIED");
    }
    finally { await direct.DeleteStream(stream); }
}
finally { await direct.Close(); }

static Message Encode(string value) => new(Encoding.UTF8.GetBytes(value));

async Task RequireConfirmationAsync(Task<Confirmation> task)
{
    var result = await task.WaitAsync(timeout);
    if (result.Code != ResponseCode.Ok)
        throw new InvalidOperationException($"Broker publication failed: {result.Code}.");
}
