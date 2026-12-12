using System.Net.Http.Json;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using SmsGateway.Api;
using SmsGateway.Domain;
using SmsGateway.Infrastructure;

internal static class HostedLoad
{
    private sealed record Stats(string Name,long Received,int Remaining,long Rejected);
    public static async Task RunAsync(string sql, Profile[] profiles,string[] users,string password,
        Func<SqlConnection,string,string,Task<DlrReceipt>> linked,CancellationToken token)
    {
        sql = new SqlConnectionStringBuilder(sql) { Pooling=true, MaxPoolSize=80 }.ConnectionString;
        using var http = new HttpClient(new HttpClientHandler { UseProxy=false, AllowAutoRedirect=false });
        async Task<Stats> Read(int i)
        {
            using var response = await http.GetAsync($"http://127.0.0.1:{5191+i}/stats",token);
            response.EnsureSuccessStatusCode();
            var stats = await response.Content.ReadFromJsonAsync<Stats>(token);
            if (stats?.Name!=profiles[i].Name || !response.Headers.Server.Any(s=>s.Product?.Name=="Microsoft-IIS"))
                throw new Exception("Invalid IIS simulator");
            return stats;
        }
        var indices=Enumerable.Range(0,10).ToArray();
        var owners=indices.Select(_=>Guid.NewGuid()).ToArray();
        var cycles=new FullCycle[10];
        var parts=new List<long>[10];
        var connections=indices.Select(_=>new SqlConnection(sql)).ToArray();
        try
        {
            // Stagger the broker fault fixtures. All customers are due together.
            foreach (var i in indices)
            {
                await connections[i].OpenAsync(token);
                cycles[i]=new FullCycle(sql,connections[i],owners[i],users[i],password,token,Guid.Parse(users[i].Split('-')[2]));
                parts[i]=await cycles[i].AdmitAndPublishAsync(true);
            }
            var builder=Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { DisableDefaults=true });
            var config=builder.Configuration;
            config.AddInMemoryCollection();
            config["ConnectionStrings:SmsGateway"]=sql;
            var section=config.GetSection("DispatchScheduling");
            section["Enabled"]="true";
            section["Redis"]="127.0.0.1:16380";
            foreach (var i in indices)
            {
                section[$"Scopes:{i}:CustomerId"]=cycles[i].Customer.ToString();
                section[$"Scopes:{i}:OwnerId"]=owners[i].ToString();
                section[$"Scopes:{i}:Epoch"]="1";
            }
            void Grant(int round)
            {
                foreach (var i in indices)
                {
                    section[$"Routes:2:Customers:{i}"]=cycles[i].Customer.ToString();
                    var fallback=(i+round)%2;
                    section[$"Routes:{fallback}:Customers:{i/2}"]=round<2 ? cycles[i].Customer.ToString() : null;
                }
            }
            for (int p=0;p<3;p++)
            {
                var route=section.GetSection($"Routes:{p}");
                route["Id"]=(p+1).ToString();
                route["Name"]=profiles[p].Name;
                route["Endpoint"]=$"http://127.0.0.1:{5191+p}/submit";
                route["Token"]=profiles[p].SubmitToken;
                route["Capacity"]="1";
                route["Tps"]="1";
                route["Priority"]=p==2?"0":"1";
                route["CostMinor"]="1";
            }
            Grant(0);
            builder.Services.AddDispatchScheduling(config);
            using var host=builder.Build();
            var initial=await Task.WhenAll(Read(0),Read(1),Read(2));
            const string offline=@"D:\SmsGateway\ProviderSimulator\Smsgateway-Simulator-3\app_offline.htm";
            using (File.Open(offline,FileMode.CreateNew)) { }
            var down=true;
            var delays=new List<double>();
            var last=new DateTime[3];
            var peak=new int[3];
            var scheduler=new SqlPartScheduler(sql);
            try
            {
                await Task.Delay(2000,token);
                using var probe=await http.GetAsync("http://127.0.0.1:5193/stats",token);
                if (probe.IsSuccessStatusCode) throw new Exception("Outage failed");
                var start=DateTime.UtcNow.AddSeconds(10);
                foreach (var i in indices)
                    for (int r=0;r<3;r++)
                        await scheduler.ScheduleAsync(cycles[i].Customer,parts[i][r],start.AddSeconds(20*r),start.AddMinutes(2),token);
                await host.StartAsync(token);
                for (int r=0;r<3;r++)
                {
                    if (r==2)
                    {
                        File.Delete(offline);
                        down=false;
                        for (var poll=0; ; poll++)
                        {
                            try
                            {
                                initial[2]=await Read(2);
                                break;
                            }
                            catch (Exception ex) when (poll<30 && ex is HttpRequestException or System.Text.Json.JsonException)
                            {
                                await Task.Delay(250,token);
                            }
                        }
                    }
                    Grant(r);
                    var due=start.AddSeconds(20*r);
                    if (DateTime.UtcNow>=due) throw new Exception($"Missed permission transition {r} by {DateTime.UtcNow-due}");
                    var pending=indices.ToHashSet();
                    while (pending.Count>0)
                    {
                        await Task.Delay(150,token);
                        if (DateTime.UtcNow>due.AddSeconds(30)) throw new Exception("Starvation");
                        for (int p=0;p<(down?2:3);p++)
                        {
                            var snapshot=await Read(p);
                            peak[p]=Math.Max(peak[p],snapshot.Remaining);
                            if (snapshot.Remaining>1 || snapshot.Rejected!=initial[p].Rejected) throw new Exception("Capacity exceeded");
                        }
                        foreach (var i in pending.ToArray())
                        {
                            await using var query=new SqlCommand("""
                                SELECT a.AttemptId,a.ProviderAccount,a.IntentRecordedAt
                                FROM messaging.SendAttempts a WITH (READPAST, READCOMMITTEDLOCK)
                                WHERE a.PartId=@part
                                """, connections[i]);
                            query.Parameters.AddWithValue("@part",parts[i][r]);
                            await using var row=await query.ExecuteReaderAsync(token);
                            if (!await row.ReadAsync(token)) continue;
                            var p=r==2?2:(i+r)%2;
                            var time=row.GetDateTime(2);
                            var ms=(time-due).TotalMilliseconds;
                            if (row.GetString(1)!=profiles[p].Name || ms < -1 || (time-last[p]).TotalMilliseconds<1000)
                                throw new Exception($"Scope, schedule or TPS violation customer={i} round={r} lag={ms}");
                            last[p]=time;
                            delays.Add(ms);
                            pending.Remove(i);
                            Console.WriteLine($"LOAD customer={cycles[i].Customer} round={r} provider={p+1} lagMs={ms:F0}");
                        }
                    }
                }
                // Wait for TX06 before stopping the worker. Never repeat an HTTP send.
                foreach (var i in indices)
                {
                    await using var completed = new SqlCommand("""
                        SELECT COUNT(*) FROM messaging.SubmitResults s
                        WHERE s.AttemptId IN (SELECT AttemptId FROM messaging.SendAttempts WHERE PartId=@part)
                        """, connections[i]);
                    completed.Parameters.AddWithValue("@part",parts[i][2]);
                    for (int poll=0; await completed.ExecuteScalarAsync(token) is not 1; poll++)
                    {
                        if (poll>=100) throw new Exception("Missing TX06");
                        await Task.Delay(150,token);
                    }
                }
            }
            finally
            {
                if (down) File.Delete(offline);
                await host.StopAsync();
            }
            var store=new SqlSubmitResultStore(sql);
            foreach (var i in indices)
            {
                for (int r=0;r<3;r++)
                {
                    var p=r==2?2:(i+r)%2;
                    await using var cmd=new SqlCommand("SELECT AttemptId FROM messaging.SendAttempts WHERE PartId=@part",connections[i]);
                    cmd.Parameters.AddWithValue("@part",parts[i][r]);
                    var id=(Guid)(await cmd.ExecuteScalarAsync(token))!;
                    var result=await store.FindResultAsync(id,token);
                    if (result?.Outcome!=AttemptState.Accepted) throw new Exception("Not accepted");
                    var receipt=await linked(connections[i],profiles[p].Name,result.ProviderMessageId!);
                    await cycles[i].SettleAsync(new SendAttempt(id,parts[i][r],p+1,1),result,receipt,p==2);
                }
                await cycles[i].VerifyAsync();
            }
            for (int p=0;p<3;p++)
                if ((await Read(p)).Received-initial[p].Received!=10 || peak[p]!=1) throw new Exception("Count or saturation failed");
            delays.Sort();
            Console.WriteLine($"HOSTED_LOAD_PASS count=30 p50={delays[14]:F0} p95={delays[28]:F0} max={delays[29]:F0}");
        }
        finally { foreach (var db in connections) await db.DisposeAsync(); }
    }
}
