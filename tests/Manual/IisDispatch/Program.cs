using System.Data;
using System.Net;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using SmsGateway.Api;
using SmsGateway.Application;
using SmsGateway.Domain;
using SmsGateway.Infrastructure;

var hostedLoad = args.Length==10 && args[0]=="--hosted-load";
var labHosted = args is ["--lab-hosted-single"] or ["--lab-hosted-multipart"] or ["--lab-hosted-failed"] or ["--lab-hosted-interactive"] or ["--lab-hosted-managed"];
var failedDlr = args is ["--lab-hosted-failed"];
var interactiveLab = args is ["--lab-hosted-interactive"];
var managedLab = args is ["--lab-hosted-managed"];
var labParts = args is ["--lab-single"] or ["--lab-hosted-single"] or ["--lab-hosted-failed"] or ["--lab-hosted-interactive"] or ["--lab-hosted-managed"] ? 1
    : args is ["--lab-multipart"] or ["--lab-hosted-multipart"] ? 3 : 0;
var full = args is ["--full"] || labParts != 0;
var routing = args is ["--routing", _];
if (!hostedLoad && !full && !routing && args.Length != 0) throw new ArgumentException("Expected --full or no arguments.");
var connectionString = Required("TX02_SQL_CONNECTION");
if (!new SqlConnectionStringBuilder(connectionString).InitialCatalog.Equals("SmsGatewayDB", StringComparison.OrdinalIgnoreCase))
    throw new InvalidOperationException("Use the development SmsGatewayDB.");
if (labHosted && !new SqlConnectionStringBuilder(connectionString).DataSource.Equals(@".\MainServer", StringComparison.OrdinalIgnoreCase))
    throw new InvalidOperationException("The hosted lab requires local SQL.");
var manifest = Environment.GetEnvironmentVariable("IIS_SIM_PROFILES")
    ?? @"D:\SmsGateway\ProviderSimulator\operator\profiles.json";
var profiles = JsonSerializer.Deserialize<Profile[]>(labParts != 0
    ? Required("TESTLAB_FIXTURE_PROFILES") : await File.ReadAllTextAsync(manifest))
    ?? throw new InvalidOperationException("Simulator profiles are missing.");
if (profiles.Length != 3 || !profiles.Select(p => p.Port).Order().SequenceEqual(labParts != 0 ? [5221, 5222, 5223] : [5191, 5192, 5193])
    || profiles.Select(p => p.GatewayPort).Distinct().Count() != 1)
    throw new InvalidOperationException("Expected three IIS profiles on ports 5191–5193 with one callback port.");

using var limit = new CancellationTokenSource(TimeSpan.FromMinutes(managedLab ? 20 : hostedLoad ? 5 : 2));
var token = limit.Token;
var rabbitPort = int.TryParse(Environment.GetEnvironmentVariable("TX02_RABBIT_PORT"), out var configuredPort) ? configuredPort : 5673;
var user = Required("TX02_RABBIT_USER");
var password = Required("TX02_RABBIT_PASSWORD");
var queue = "iis-dispatch-e2e-" + Guid.NewGuid().ToString("N");
var settings = new Dictionary<string, string?>
{
    ["ConnectionStrings:SmsGateway"] = connectionString,
    ["DlrProcessing:Enabled"] = "true",
    ["DlrProcessing:Host"] = "127.0.0.1",
    ["DlrProcessing:Port"] = rabbitPort.ToString(),
    ["DlrProcessing:VirtualHost"] = "/",
    ["DlrProcessing:Queue"] = queue,
    ["DlrProcessing:User"] = user,
    ["DlrProcessing:Password"] = password,
    ["DlrProcessing:Simulator:Enabled"] = "true"
};
for (var index = 0; index < profiles.Length; index++)
{
    settings[$"DlrProcessing:Simulator:Providers:{index}:ProviderAccount"] = profiles[index].Name;
    settings[$"DlrProcessing:Simulator:Providers:{index}:TokenSha256"] = profiles[index].DlrTokenSha256;
}
var builder = WebApplication.CreateBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
builder.WebHost.UseUrls($"http://127.0.0.1:{profiles[0].GatewayPort}");
builder.Configuration.AddInMemoryCollection(settings);
builder.Services.AddDlrProcessing(builder.Configuration);
await using var app = builder.Build();
app.MapDlrSimulator();
await app.StartAsync(token);
var brokerConfig = new ConnectionFactory { HostName = "127.0.0.1", Port = rabbitPort, UserName = user, Password = password };
await using var broker = await brokerConfig.CreateConnectionAsync(token);

try
{
    await WaitForQueueAsync(broker, queue, token);
    await using var observation = new SqlConnection(connectionString);
    await observation.OpenAsync(token);
    if (hostedLoad)
    {
        await HostedLoad.RunAsync(connectionString, profiles, [user,..args.Skip(1)], password,
            (db,name,id)=>WaitForReceiptAsync(db,name,id,"Linked",token),token);
        return;
    }
    if (routing)
    {
        await RunRoutesAsync();
        return;
    }
    var owner = Guid.NewGuid();
    var cycle = full ? new FullCycle(connectionString, observation, owner, user, password, token, labParts: labParts,
        hostedSimulator: labHosted ? profiles[0] : null, failedHostedDlr: failedDlr, hostedDlrQueue: queue,
        interactiveLab: interactiveLab, managedLab: managedLab) : null;
    var parts = cycle == null ? await SeedAsync(observation, owner, token) : await cycle.AdmitAndPublishAsync();
    if (labHosted) return;
    var store = new SqlSubmitResultStore(connectionString);
    using var checkHttp = new HttpClient(new HttpClientHandler { UseProxy = false, AllowAutoRedirect = false });
    await using var ingress = await QuorumDlrIngress.OpenAsync(broker, queue, token);
    for (var index = 0; index < (labParts == 1 ? 1 : profiles.Length); index++)
    {
        var profile = profiles[index];
        using var health = await checkHttp.GetAsync($"http://127.0.0.1:{profile.Port}/stats", token);
        if (health.StatusCode != HttpStatusCode.OK || (labParts == 0 && !health.Headers.Server.Any(s => s.Product?.Name == "Microsoft-IIS")))
            throw new InvalidOperationException($"Port {profile.Port} did not respond from IIS.");
        var before = full ? await ReceivedAsync(health, token) : 0;
        using var adapter = new IisSimulatorSubmitter(new Uri($"http://127.0.0.1:{profile.Port}/submit"), profile.SubmitToken, index + 1);
        var submitter = new CountedSubmitter(adapter);
        DlrReceipt? earlyReceipt = null;
        var observationStore = new ObservedStore(store, async (id, result, ct) =>
        {
            if (result.Outcome != AttemptState.Accepted) return;
            await using var check = new SqlCommand("""
                SELECT COUNT(*) FROM messaging.SendAttempts a
                WHERE a.AttemptId = @attempt AND a.State = 'IntentRecorded'
                AND NOT EXISTS (SELECT 1 FROM messaging.SubmitResults r WHERE r.AttemptId = a.AttemptId);
                """, observation);
            check.Parameters.Add("@attempt", SqlDbType.UniqueIdentifier).Value = id;
            if (await check.ExecuteScalarAsync(ct) is not 1)
                throw new InvalidOperationException("The TX05 intent was not durable before TX06.");
            earlyReceipt = await WaitForReceiptAsync(observation, profile.Name, result.ProviderMessageId!, "PendingCorrelation", ct);
        }, token);
        var processor = new SubmitResultProcessor(observationStore, submitter);
        var candidates = full ? 1 : 4;
        for (var candidate = 0; candidate < candidates; candidate++)
        {
            var part = parts[index * candidates + candidate];
            if (cycle != null) await cycle.TakeAsync(part, index + 1);
            var attempt = new SendAttempt(Guid.NewGuid(), part, index + 1, 1);
            if (!await store.ClaimAsync(attempt, 1, profile.Name, owner, token))
                throw new InvalidOperationException("Claim failed.");
            var result = await processor.SubmitAsync(attempt, 1, profile.Name, owner, token);
            if (result.Outcome == AttemptState.Ambiguous)
            {
                if (candidate == candidates - 1) throw new InvalidOperationException($"No accepted fixture on IIS port {profile.Port}.");
                // Use a distinct synthetic part. Leave this ambiguous attempt parked.
                continue;
            }
            if (result.Outcome != AttemptState.Accepted)
                throw new InvalidOperationException("Unexpected simulator result.");

            var external = result.ProviderMessageId!;
            var pendingId = earlyReceipt?.ReceiptId ?? throw new InvalidOperationException("The early DLR was not observed.");
            var receipt = await WaitForReceiptAsync(observation, profile.Name, external, "Linked", token, pendingId);
            var calls = submitter.Calls;
            var replay = await processor.SubmitAsync(attempt, 1, profile.Name, owner, token);
            if (replay.ResultEventId != result.ResultEventId || replay.ProviderMessageId != external || submitter.Calls != calls)
                throw new InvalidOperationException("TX06 replay repeated the HTTP submission.");

            await ingress.AcceptAsync(receipt, token);
            var duplicate = receipt with { ReceiptId = Guid.NewGuid() };
            await ingress.AcceptAsync(duplicate, token);
            await WaitForReceiptAsync(observation, profile.Name, external, "Duplicate", token, duplicate.ReceiptId);
            await RequireUniqueEffectsAsync(observation, receipt, attempt, result, token);
            if (cycle != null)
            {
                await cycle.SettleAsync(attempt, result, receipt, index == 2);
                using var stats = await checkHttp.GetAsync($"http://127.0.0.1:{profile.Port}/stats", token);
                if (await ReceivedAsync(stats, token) != before + 1)
                    throw new InvalidOperationException($"Expected one HTTP submit on {profile.Port}.");
            }
            Console.WriteLine($"Simulator {profile.Port} TX05=durable TX06=accepted DLR=PendingCorrelation->Linked replay=no-extra-effect");
            break;
        }
    }
    if (cycle != null) await cycle.VerifyAsync();
}
finally
{
    await app.StopAsync();
    await using var cleanup = await broker.CreateChannelAsync();
    await cleanup.QueueDeleteAsync(queue);
}

async Task RunRoutesAsync()
{
    await using var a = new SqlConnection(connectionString);
    await using var b = new SqlConnection(connectionString);
    await a.OpenAsync(token);
    await b.OpenAsync(token);
    var owners = new[] { Guid.NewGuid(), Guid.NewGuid() };
    var cycles = new[] { new FullCycle(connectionString,a,owners[0],user,password,token),
        new FullCycle(connectionString,b,owners[1],args[1],password,token,Guid.Parse(args[1].Split('-')[2])) };
    var parts = await Task.WhenAll(cycles.Select(c=>c.AdmitAndPublishAsync()));
    var routes = profiles.Select((p,i)=>new SimulatorRoute {
        Id=i+1, Name=p.Name, Token=p.SubmitToken, Endpoint=new Uri($"http://127.0.0.1:{p.Port}/submit"),
        Capacity=4,Tps=2,Priority=i==2?0:1,CostMinor=i+1,
        Customers=i==2 ? cycles.Select(c=>c.Customer).ToArray() : [cycles[i].Customer]
    }).ToArray();
    using var router = new SimulatorRouter(routes,"127.0.0.1:16380");
    using var http = new HttpClient(new HttpClientHandler { UseProxy=false, AllowAutoRedirect=false });
    async Task<long> CountAsync(Profile p)
    {
        using var response = await http.GetAsync($"http://127.0.0.1:{p.Port}/stats",token);
        if (!response.Headers.Server.Any(s=>s.Product?.Name=="Microsoft-IIS")) throw new Exception("Expected IIS");
        return await ReceivedAsync(response,token);
    }
    var before = await Task.WhenAll(profiles.Select(CountAsync));
    async Task SendAsync(int i,int round)
    {
        var scope = new RoutingScope(cycles[i].Customer,owners[i],1);
        while (!await router.DispatchAsync(connectionString,scope,async (route,attempt)=>{
            if (route.Id!=(round==0?3:i+1) || attempt.PartId!=parts[i][round]) throw new Exception("Route isolation failed");
            using var adapter=new IisSimulatorSubmitter(route.Endpoint,route.Token,route.Id);
            var processor=new SubmitResultProcessor(new SqlSubmitResultStore(connectionString),adapter);
            Task<SubmitResult> Submit()=>processor.SubmitAsync(attempt,1,route.Name,owners[i],token);
            var result=await Submit();
            if (result.Outcome!=AttemptState.Accepted || (await Submit()).ResultEventId!=result.ResultEventId)
                throw new Exception("Replay failed");
            var receipt=await WaitForReceiptAsync(i==0?a:b,route.Name,result.ProviderMessageId!,"Linked",token);
            await cycles[i].SettleAsync(attempt,result,receipt,route.Id==3);
            Console.WriteLine($"customer={cycles[i].Customer} part={attempt.PartId} IIS={route.Endpoint.Port}");
        },token)) await Task.Delay(150,token);
    }
    await Task.WhenAll(SendAsync(0,0),SendAsync(1,0));
    if (await CountAsync(profiles[2])!=before[2]+2) throw new Exception("Incorrect shared count");
    const string offline=@"D:\SmsGateway\ProviderSimulator\Smsgateway-Simulator-3\app_offline.htm";
    using (File.Open(offline,FileMode.CreateNew)) { }
    try
    {
        await Task.Delay(2000,token);
        using var probe=await http.GetAsync("http://127.0.0.1:5193/stats",token);
        if (probe.IsSuccessStatusCode) throw new Exception("Expected outage");
        for (int round=1;round<3;round++) await Task.WhenAll(SendAsync(0,round),SendAsync(1,round));
    }
    finally { File.Delete(offline); }
    for (int i=0;i<2;i++)
    {
        if (await CountAsync(profiles[i])!=before[i]+2) throw new Exception("Incorrect fallback count");
        await cycles[i].VerifyAsync();
    }
    await CountAsync(profiles[2]);
    Console.WriteLine("ROUTING_PASS");
}

static async Task<long> ReceivedAsync(HttpResponseMessage response, CancellationToken token)
{
    response.EnsureSuccessStatusCode();
    using var stats = JsonDocument.Parse(await response.Content.ReadAsByteArrayAsync(token));
    return stats.RootElement.GetProperty("received").GetInt64();
}

static string Required(string name) =>
    Environment.GetEnvironmentVariable(name) ?? throw new InvalidOperationException($"Set {name}.");

static async Task WaitForQueueAsync(IConnection broker, string queue, CancellationToken token)
{
    for (var count = 0; count < 30; count++)
    {
        try
        {
            await using var channel = await broker.CreateChannelAsync(cancellationToken: token);
            await channel.QueueDeclarePassiveAsync(queue, cancellationToken: token);
            return;
        }
        catch (OperationInterruptedException error) when (error.ShutdownReason?.ReplyCode == 404)
        {
            await Task.Delay(150, token);
        }
    }
    throw new TimeoutException("The DLR worker queue was not ready.");
}

static async Task<List<long>> SeedAsync(SqlConnection sql, Guid owner, CancellationToken token)
{
    await using var command = new SqlCommand("""
        SET NOCOUNT ON;
        SET XACT_ABORT ON;
        BEGIN TRAN;
        INSERT customer.Tenants(Code, DisplayName) VALUES (@code, 'IIS simulator test only');
        DECLARE @tenant bigint = SCOPE_IDENTITY();
        INSERT customer.Customers(TenantId, Code) VALUES (@tenant, @code);
        DECLARE @customer bigint = SCOPE_IDENTITY();
        INSERT customer.AdmissionCredit VALUES (@customer, 'IRR', 88);
        INSERT messaging.DispatchOwners VALUES (@customer, @owner, 1);
        DECLARE @now datetime2(3) = SYSUTCDATETIME(), @event uniqueidentifier = NEWID();
        INSERT messaging.Submissions(CustomerId, ReceivedAt) VALUES (@customer, @now);
        DECLARE @submission bigint = SCOPE_IDENTITY();
        INSERT messaging.Messages(SubmissionId, Recipient) VALUES (@submission, '+12025550123');
        DECLARE @message bigint = SCOPE_IDENTITY();
        INSERT messaging.Parts(MessageId, Ordinal, Encoding, Payload)
            SELECT @message, n, 0, 0x41 FROM (VALUES (1),(2),(3),(4),(5),(6),(7),(8),(9),(10),(11),(12)) v(n);
        INSERT messaging.AdmissionReservations (SubmissionId, Currency, UnitPriceMinor, TotalMinor, PolicyVersionId)
            VALUES (@submission, 'IRR', 1, 12, 1);
        INSERT integration.OutboxEvents (EventId, SubmissionId, EventType, SchemaVersion, Payload, CreatedAt, PublishedAt)
            VALUES (@event, @submission, 'AdmissionRecorded', 1, 0x7B7D, @now, @now);
        INSERT integration.PublicationConfirmations VALUES (@event, NEWID(), 'iis-e2e-fixture', 0, @now);
        COMMIT;
        SELECT Id FROM messaging.Parts WHERE MessageId = @message ORDER BY Ordinal;
        """, sql);
    command.Parameters.Add("@owner", SqlDbType.UniqueIdentifier).Value = owner;
    command.Parameters.Add("@code", SqlDbType.VarChar, 64).Value = $"iis-e2e-{owner:N}";
    await using var rows = await command.ExecuteReaderAsync(token);
    var parts = new List<long>();
    while (await rows.ReadAsync(token)) parts.Add(rows.GetInt64(0));
    if (parts.Count != 12) throw new InvalidOperationException("Incomplete IIS dispatch fixture.");
    return parts;
}

static async Task<DlrReceipt> WaitForReceiptAsync(SqlConnection sql, string provider, string externalId, string state,
    CancellationToken token, Guid? receiptId = null)
{
    await using var command = new SqlCommand("""
        SELECT ReceiptId, RawPayload, ReceivedAt FROM integration.InboundReceipts
        WHERE ProviderAccount = @provider AND ProcessingState = @state
          AND (@id IS NULL OR ReceiptId = @id)
          AND JSON_VALUE(CASE WHEN ISJSON(CONVERT(varchar(max), RawPayload)) = 1
                THEN CONVERT(varchar(max), RawPayload) ELSE '{}' END, '$.externalId') = @external;
        """, sql);
    command.Parameters.Add("@provider", SqlDbType.VarChar, 128).Value = provider;
    command.Parameters.Add("@state", SqlDbType.VarChar, 32).Value = state;
    command.Parameters.Add("@external", SqlDbType.VarChar, 128).Value = externalId;
    command.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = (object?)receiptId ?? DBNull.Value;
    for (var poll = 0; poll < 80; poll++)
    {
        await using (var row = await command.ExecuteReaderAsync(token))
        {
            if (await row.ReadAsync(token))
                return new DlrReceipt(row.GetGuid(0), provider, row.GetFieldValue<byte[]>(1),
                    DateTime.SpecifyKind(row.GetDateTime(2), DateTimeKind.Utc));
        }
        await Task.Delay(150, token);
    }
    throw new TimeoutException($"The IIS DLR did not reach {state}.");
}

static async Task RequireUniqueEffectsAsync(SqlConnection sql, DlrReceipt receipt, SendAttempt attempt,
    SubmitResult result, CancellationToken token)
{
    await using var check = new SqlCommand("""
        SELECT (SELECT COUNT(*) FROM messaging.SubmitResults WHERE AttemptId = @attempt AND ResultEventId = @result),
               (SELECT COUNT(*) FROM integration.ProviderAttemptCorrelations WHERE AttemptId = @attempt
                    AND AcceptedEvidenceId = @result AND ProviderAccount = @provider AND ExternalId = @external),
               (SELECT COUNT(*) FROM integration.DlrSemanticEvents WHERE AttemptId = @attempt AND ReceiptId = @receipt),
               (SELECT COUNT(*) FROM integration.DlrSemanticEvents WHERE PartId = @part),
               (SELECT COUNT(*) FROM integration.PartDeliveryStates WHERE PartId = @part AND LastReceiptId = @receipt),
               (SELECT COUNT(*) FROM customer.DlrFinancialReviewIntents WHERE PartId = @part AND SourceReceiptId = @receipt),
               (SELECT COUNT(*) FROM integration.DlrQuarantine WHERE ReceiptId = @receipt),
               (SELECT COUNT(*) FROM integration.InboundReceipts WHERE ReceiptId = @receipt AND ProcessingState = 'Linked');
        """, sql);
    check.Parameters.Add("@attempt", SqlDbType.UniqueIdentifier).Value = attempt.Id;
    check.Parameters.Add("@result", SqlDbType.UniqueIdentifier).Value = result.ResultEventId;
    check.Parameters.Add("@provider", SqlDbType.VarChar, 128).Value = receipt.ProviderAccount;
    check.Parameters.Add("@external", SqlDbType.VarChar, 128).Value = result.ProviderMessageId!;
    check.Parameters.Add("@receipt", SqlDbType.UniqueIdentifier).Value = receipt.ReceiptId;
    check.Parameters.Add("@part", SqlDbType.BigInt).Value = attempt.PartId;
    await using var row = await check.ExecuteReaderAsync(token);
    if (!await row.ReadAsync(token) || Enumerable.Range(0, 8).Any(i => row.GetInt32(i) != (i == 6 ? 0 : 1)))
        throw new InvalidOperationException("The durable results after IIS/DLR replay were not unique.");
}

internal sealed record Profile(string Name, int Port, string SubmitToken, string DlrTokenSha256, int GatewayPort);

internal sealed class CountedSubmitter(ISmsSubmitter next) : ISmsSubmitter
{
    public int Calls { get; private set; }

    public Task<ProviderSubmitResponse> SubmitAsync(SendAttempt attempt, CancellationToken token)
    {
        Calls++;
        return next.SubmitAsync(attempt, token);
    }
}

internal sealed class ObservedStore(ISubmitResultStore next, Func<Guid, SubmitResult, CancellationToken, Task> beforeCommit,
    CancellationToken testToken) : ISubmitResultStore
{
    public Task<bool> RecordIntentAsync(SendAttempt attempt, int attemptNo, string providerAccount, Guid ownerId,
        CancellationToken token) => next.RecordIntentAsync(attempt, attemptNo, providerAccount, ownerId, token);

    public Task<SubmitResult?> FindResultAsync(Guid attemptId, CancellationToken token) => next.FindResultAsync(attemptId, token);

    public async Task<bool> RecordResultAsync(Guid attemptId, SubmitResult result, CancellationToken token)
    {
        await beforeCommit(attemptId, result, testToken);
        return await next.RecordResultAsync(attemptId, result, token);
    }
}
