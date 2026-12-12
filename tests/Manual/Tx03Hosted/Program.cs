using System.Data;
using System.Diagnostics;
using System.Net;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using SmsGateway.Api;
using SmsGateway.Infrastructure;

var connection = Environment.GetEnvironmentVariable("TX02_SQL_CONNECTION")
    ?? throw new InvalidOperationException("Development SQL connection is required.");
if (!new SqlConnectionStringBuilder(connection).InitialCatalog.Equals("SmsGatewayDB", StringComparison.OrdinalIgnoreCase))
    throw new InvalidOperationException("Only development SmsGatewayDB is allowed.");
var manifest = Environment.GetEnvironmentVariable("IIS_SIM_PROFILES")
    ?? @"D:\SmsGateway\ProviderSimulator\operator\profiles.json";
using var profiles = JsonDocument.Parse(await File.ReadAllTextAsync(manifest));
var redisTest = Environment.GetEnvironmentVariable("TX03_REDIS_TEST_PORT");
var profileIndex = int.Parse(Environment.GetEnvironmentVariable("TX03_PROFILE_INDEX") ?? "0");
var profile = profiles.RootElement[profileIndex];
var port = profile.GetProperty("Port").GetInt32();
if (port != 5191 + profileIndex || profileIndex is < 0 or > 2)
    throw new InvalidOperationException("Unexpected IIS fixture port.");
var provider = profile.GetProperty("Name").GetString()!;
var token = profile.GetProperty("SubmitToken").GetString()!;
using var http = new HttpClient(new HttpClientHandler { UseProxy = false });
var endpoint = $"http://127.0.0.1:{port}/submit";
var statsEndpoint = $"http://127.0.0.1:{port}/stats";
using (var response = await http.GetAsync(statsEndpoint))
{
    if (response.StatusCode != HttpStatusCode.OK || !response.Headers.Server.Any(s => s.Product?.Name == "Microsoft-IIS"))
        throw new InvalidOperationException("The IIS simulator is not running.");
}

if (args is ["--worker", var customerArg, var ownerArg])
{
    var builder = Host.CreateApplicationBuilder();
    builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
    {
        ["ConnectionStrings:SmsGateway"] = connection,
        ["DispatchScheduling:Enabled"] = "true",
        ["DispatchScheduling:CustomerId"] = customerArg,
        ["DispatchScheduling:OwnerId"] = ownerArg,
        ["DispatchScheduling:Epoch"] = "1",
        ["DispatchScheduling:ProviderAccountId"] = (profileIndex + 1).ToString(),
        ["DispatchScheduling:ProviderAccount"] = provider,
        ["DispatchScheduling:Endpoint"] = endpoint,
        ["DispatchScheduling:Token"] = token,
        ["DispatchScheduling:Redis"] = redisTest == null ? null : $"127.0.0.1:{int.Parse(redisTest)}",
        ["DispatchScheduling:ProviderTps"] = redisTest == null ? "0" : "1",
        ["DispatchScheduling:BatchSize"] = "4",
        ["DispatchScheduling:PollMilliseconds"] = "200"
    });
    builder.Services.AddDispatchScheduling(builder.Configuration);
    await builder.Build().RunAsync();
    return;
}
if (args.Length != 0) throw new ArgumentException("Unknown test mode.");

await using var db = new SqlConnection(connection);
await db.OpenAsync();
var owner = Guid.NewGuid();
await using var seed = new SqlCommand("""
    SET XACT_ABORT ON; BEGIN TRAN;
    INSERT customer.Tenants(Code,DisplayName) VALUES(@code,'TX03 hosted fixture');
    DECLARE @tenant bigint=SCOPE_IDENTITY();
    INSERT customer.Customers(TenantId,Code) VALUES(@tenant,@code);
    DECLARE @customer bigint=SCOPE_IDENTITY();
    INSERT customer.AdmissionCredit VALUES(@customer,'IRR',88);
    INSERT messaging.DispatchOwners VALUES(@customer,@owner,1);
    DECLARE @now datetime2(3)=SYSUTCDATETIME(),@event uniqueidentifier=NEWID();
    INSERT messaging.Submissions(CustomerId,ReceivedAt) VALUES(@customer,@now);
    DECLARE @submission bigint=SCOPE_IDENTITY();
    INSERT messaging.Messages(SubmissionId,Recipient) VALUES(@submission,'+12025550123');
    DECLARE @message bigint=SCOPE_IDENTITY();
    INSERT messaging.Parts(MessageId,Ordinal,Encoding,Payload)
      SELECT @message,n,0,0x41 FROM (VALUES(1),(2),(3),(4)) v(n);
    INSERT messaging.AdmissionReservations(SubmissionId,Currency,UnitPriceMinor,TotalMinor,PolicyVersionId)
      VALUES(@submission,'IRR',1,4,1);
    INSERT integration.OutboxEvents(EventId,SubmissionId,EventType,SchemaVersion,Payload,CreatedAt,PublishedAt)
      VALUES(@event,@submission,'AdmissionRecorded',1,0x7B7D,@now,@now);
    INSERT integration.PublicationConfirmations VALUES(@event,NEWID(),'tx03-hosted-fixture',0,@now);
    COMMIT;
    SELECT @customer; SELECT Id FROM messaging.Parts WHERE MessageId=@message ORDER BY Ordinal;
    """, db);
seed.Parameters.Add("@code", SqlDbType.VarChar,64).Value = "tx03-hosted-"+owner.ToString("N");
seed.Parameters.Add("@owner",SqlDbType.UniqueIdentifier).Value=owner;
long customer;
var parts = new List<long>();
await using (var rows=await seed.ExecuteReaderAsync())
{
    if (!await rows.ReadAsync()) throw new InvalidOperationException("Fixture customer missing.");
    customer=rows.GetInt64(0);
    await rows.NextResultAsync();
    while (await rows.ReadAsync()) parts.Add(rows.GetInt64(0));
}
if (parts.Count!=4) throw new InvalidOperationException("Fixture parts missing.");
var scheduler=new SqlPartScheduler(connection);
var now=DateTime.UtcNow;
await scheduler.ScheduleAsync(customer,parts[0],now.AddSeconds(4),now.AddMinutes(2),default);
await scheduler.ScheduleAsync(customer,parts[1],now.AddSeconds(-4),now.AddSeconds(-2),default);
await scheduler.ScheduleAsync(customer,parts[2],now.AddSeconds(-4),now.AddMinutes(2),default);
await scheduler.ScheduleAsync(customer,parts[3],now.AddHours(1),now.AddHours(2),default);
var ambiguous=Guid.NewGuid();
await using(var mark=new SqlCommand("""
    INSERT messaging.SendAttempts(AttemptId,PartId,AttemptNo,ProviderAccount,Epoch,State,IntentRecordedAt)
    VALUES(@attempt,@part,1,@provider,1,'Ambiguous',SYSUTCDATETIME());
    """,db))
{
    mark.Parameters.Add("@attempt",SqlDbType.UniqueIdentifier).Value=ambiguous;
    mark.Parameters.Add("@part",SqlDbType.BigInt).Value=parts[2];
    mark.Parameters.Add("@provider",SqlDbType.VarChar,128).Value=provider;
    await mark.ExecuteNonQueryAsync();
}
var before=await ReceivedAsync();
if (redisTest != null)
{
    await VerifyRecoveryAsync();
    return;
}
using var first=StartWorker();
try
{
    await Task.Delay(1500);
    if(await ReceivedAsync()!=before || await AttemptCountAsync(parts[0])!=0)
        throw new InvalidOperationException("The not-yet-due part was dispatched.");
    var deadline=DateTime.UtcNow.AddSeconds(25);
    while(DateTime.UtcNow<deadline && await ResultCountAsync(parts[0])==0) await Task.Delay(200);
    if(await ResultCountAsync(parts[0])!=1 || await AttemptCountAsync(parts[0])!=1)
        throw new InvalidOperationException("Due part had no durable accepted TX06 result.");
    await StopAsync(first); // actual process termination after durable TX06 evidence
    var afterKill=await ReceivedAsync();
    if(afterKill!=before+1) throw new InvalidOperationException("Expected exactly one IIS submit request.");
    using var second=StartWorker();
    try { await Task.Delay(2500); }
    finally { await StopAsync(second); }
    if(await ReceivedAsync()!=afterKill || await AttemptCountAsync(parts[0])!=1)
        throw new InvalidOperationException("Restart resent the already attempted part.");
    if(await AttemptCountAsync(parts[1])!=0 || await AttemptCountAsync(parts[2])!=1
        || await AttemptCountAsync(parts[3])!=0)
        throw new InvalidOperationException("Expired, ambiguous or future part was dispatched.");
    Console.WriteLine("TX03_IIS_DUE_EXPIRY_AMBIGUOUS_KILL_RESTART_NO_RESEND_PASSED");
}
finally { await StopAsync(first); }

async Task VerifyRecoveryAsync()
{
    // The runner disconnects the isolated Redis before the part becomes due.
    using var worker = StartWorker();
    try
    {
        await Task.Delay(7500);
        if (worker.HasExited || await ReceivedAsync() != before || await AttemptCountAsync(parts[0]) != 0)
            throw new InvalidOperationException("Worker exited or submitted during outage.");
        Console.WriteLine($"REDIS_OFFLINE_OK {port}");
        var deadline = DateTime.UtcNow.AddSeconds(50);
        while (DateTime.UtcNow < deadline && await ResultCountAsync(parts[0]) == 0)
            await Task.Delay(200);
        if (await ResultCountAsync(parts[0]) != 1)
            throw new InvalidOperationException("Missing accepted SQL result after Redis recovery.");
        await Task.Delay(1600);
        if (await ReceivedAsync() != before + 1 || await AttemptCountAsync(parts[0]) != 1
            || await AttemptCountAsync(parts[1]) != 0 || await AttemptCountAsync(parts[2]) != 1
            || await AttemptCountAsync(parts[3]) != 0)
            throw new InvalidOperationException("Unexpected submit count after rebuild.");
        Console.WriteLine($"REDIS_REBUILT_ONCE {port}");
        var broker = $"127.0.0.1:{int.Parse(redisTest!)}";
        var account = customer + 100000;
        using var left = new RedisReadyQueue(broker, customer, owner, 1, account, 1);
        using var right = new RedisReadyQueue(broker, customer + 1, Guid.NewGuid(), 1, account, 1);
        await left.RebuildAsync([long.MaxValue], default);
        await right.RebuildAsync([2], default);
        if (await left.TakeAsync(default) != null) throw new Exception("Missing cold-start guard.");
        await Task.Delay(1100);
        var grants = await Task.WhenAll(left.TakeAsync(default), right.TakeAsync(default));
        if (grants.Count(id => id.HasValue) != 1) throw new Exception("Shared TPS exceeded.");
        await Task.Delay(1100);
        var next = await Task.WhenAll(left.TakeAsync(default), right.TakeAsync(default));
        if (next.Count(id => id.HasValue) != 1 ||
            (grants[0] ?? next[0]) != long.MaxValue || (grants[1] ?? next[1]) != 2)
            throw new Exception("Queue lost a throttled part.");
        Console.WriteLine($"REDIS_SHARED_TPS_OK {port}");
    }
    finally { await StopAsync(worker); }
}

Process StartWorker()
{
    var ownDll=Path.Combine(AppContext.BaseDirectory,"Tx03Hosted.dll");
    var start=new ProcessStartInfo("dotnet") { UseShellExecute=false, CreateNoWindow=true };
    start.ArgumentList.Add(ownDll); start.ArgumentList.Add("--worker");
    start.ArgumentList.Add(customer.ToString()); start.ArgumentList.Add(owner.ToString());
    return Process.Start(start) ?? throw new InvalidOperationException("Worker process did not start.");
}
async Task StopAsync(Process process)
{
    if (!process.HasExited) { process.Kill(entireProcessTree:true); await process.WaitForExitAsync(); }
}
async Task<long> ReceivedAsync()
{
    using var response=await http.GetAsync(statsEndpoint);
    response.EnsureSuccessStatusCode();
    using var json=JsonDocument.Parse(await response.Content.ReadAsStringAsync());
    return json.RootElement.GetProperty("received").GetInt64();
}
async Task<int> AttemptCountAsync(long part)
{
    await using var check=new SqlCommand("SELECT COUNT(*) FROM messaging.SendAttempts WHERE PartId=@part",db);
    check.Parameters.Add("@part",SqlDbType.BigInt).Value=part;
    return (int)(await check.ExecuteScalarAsync())!;
}
async Task<int> ResultCountAsync(long part)
{
    await using var check=new SqlCommand("SELECT COUNT(*) FROM messaging.SubmitResults r JOIN messaging.SendAttempts a ON a.AttemptId=r.AttemptId WHERE a.PartId=@part AND r.Outcome='Accepted'",db);
    check.Parameters.Add("@part",SqlDbType.BigInt).Value=part;
    return (int)(await check.ExecuteScalarAsync())!;
}
