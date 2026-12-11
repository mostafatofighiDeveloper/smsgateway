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
var profile = profiles.RootElement[0];
var port = profile.GetProperty("Port").GetInt32();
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
        ["DispatchScheduling:ProviderAccountId"] = "1",
        ["DispatchScheduling:ProviderAccount"] = provider,
        ["DispatchScheduling:Endpoint"] = endpoint,
        ["DispatchScheduling:Token"] = token,
        ["DispatchScheduling:BatchSize"] = "1",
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
