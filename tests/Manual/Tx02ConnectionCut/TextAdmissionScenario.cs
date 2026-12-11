using System.Data;
using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using Microsoft.AspNetCore.Http;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;
using SmsGateway.Api;

internal static class TextAdmissionScenario
{
    public static async Task RunAsync()
    {
        var connection=Environment.GetEnvironmentVariable("TX02_SQL_CONNECTION")!;
        if (!new SqlConnectionStringBuilder(connection).InitialCatalog.Equals("SmsGatewayDB",StringComparison.OrdinalIgnoreCase))
            throw new InvalidOperationException("Development SQL only.");
        await using var db=new SqlConnection(connection);
        await db.OpenAsync();
        var id=Guid.NewGuid();
        var producer="tx01-text-"+id.ToString("N");
        await using var setup=new SqlCommand("""
            SET XACT_ABORT ON; BEGIN TRAN;
            INSERT customer.Tenants(Code,DisplayName) VALUES(@producer,'TX01 text test');
            DECLARE @tenant bigint=SCOPE_IDENTITY();
            INSERT customer.Customers(TenantId,Code) VALUES(@tenant,@producer);
            DECLARE @customer bigint=SCOPE_IDENTITY();
            INSERT customer.AdmissionCredit VALUES(@customer,'IRR',1000);
            INSERT integration.StreamProducers VALUES(@producer,@producer,1);
            INSERT integration.StreamPublisherAuthorities(ProducerName,StreamName,VirtualHost,ScopeId,Generation)
              VALUES(@producer,@producer,'/',@scope,1);
            INSERT integration.StreamIncarnations(ProducerName,Incarnation) VALUES(@producer,@scope);
            INSERT integration.StreamRelayBudgets(Incarnation,Capacity,Reserved) VALUES(@scope,100,1);
            INSERT integration.AdmissionPublisherRoutes(CustomerId,ProducerName) VALUES(@customer,@producer);
            COMMIT; SELECT @customer;
            """,db);
        setup.Parameters.Add("@producer",SqlDbType.NVarChar,128).Value=producer;
        setup.Parameters.Add("@scope",SqlDbType.UniqueIdentifier).Value=id;
        var customer=(long)(await setup.ExecuteScalarAsync())!;
        var secret=Convert.ToHexString(RandomNumberGenerator.GetBytes(32));
        var config=new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string,string?>
        {
            ["ConnectionStrings:SmsGateway"]=connection,
            ["Admission:TrustedClient:Sha256"]=Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(secret))),
            ["Admission:TrustedClient:ExpiresAt"]=DateTimeOffset.UtcNow.AddHours(1).ToString("O"),
            ["Admission:TrustedClient:CustomerId"]=customer.ToString(),
            ["Admission:TrustedClient:UnitPriceMinor"]="10",
            ["Admission:TrustedClient:PolicyVersionId"]="1",
            ["Admission:TrustedClient:Scope"]="text-test",
            ["Admission:TrustedClient:Currency"]="IRR"
        }).Build();
        var request=new TextAdmissionRequest("+12025550123","TestSender",new string('A',161));
        async Task<int> CallAsync(string key,TextAdmissionRequest input)
        {
            var context=new DefaultHttpContext();
            context.Request.Scheme="https";
            context.Request.Headers.Authorization="Bearer "+secret;
            context.Request.Headers["Idempotency-Key"]=key;
            var result=await TextAdmissionEndpoint.Handle(context,input,config,default);
            return (result as IStatusCodeHttpResult)?.StatusCode ?? throw new InvalidOperationException("No API status.");
        }
        if(await CallAsync("without-policy",request)!=422) throw new InvalidOperationException("Missing sender/consent accepted.");
        await using var authorize=new SqlCommand("""
            INSERT customer.AuthorizedSenders(CustomerId,Sender,ValidFrom,EvidenceId)
              VALUES(@customer,'TestSender',DATEADD(day,-1,SYSUTCDATETIME()),NEWID());
            """,db);
        authorize.Parameters.Add("@customer",SqlDbType.BigInt).Value=customer;
        await authorize.ExecuteNonQueryAsync();
        if(await CallAsync("without-consent",request)!=422) throw new InvalidOperationException("Missing consent accepted.");
        await using var consent=new SqlCommand("""
            INSERT customer.RecipientConsents(CustomerId,Recipient,GrantedAt,EvidenceId)
              VALUES(@customer,'+12025550123',DATEADD(day,-1,SYSUTCDATETIME()),NEWID());
            """,db);
        consent.Parameters.Add("@customer",SqlDbType.BigInt).Value=customer;
        await consent.ExecuteNonQueryAsync();
        if(await CallAsync("valid",request)!=200 || await CallAsync("valid",request)!=200
            || await CallAsync("valid",request with { Text="changed" })!=409)
            throw new InvalidOperationException("Admission or replay failed.");
        using(var listener=new TcpListener(IPAddress.Loopback,0))
        {
            listener.Start();
            var port=((IPEndPoint)listener.LocalEndpoint).Port;
            listener.Stop();
            var apiDll=Path.Combine(AppContext.BaseDirectory,"SmsGateway.Api.dll");
            var start=new ProcessStartInfo("dotnet") { UseShellExecute=false, CreateNoWindow=true };
            start.ArgumentList.Add(apiDll);
            start.ArgumentList.Add("--urls");
            start.ArgumentList.Add($"https://127.0.0.1:{port}");
            start.Environment["ASPNETCORE_ENVIRONMENT"]="Development";
            start.Environment["ConnectionStrings__SmsGateway"]=connection;
            foreach(var pair in config.AsEnumerable().Where(p => p.Key.StartsWith("Admission:TrustedClient:",StringComparison.Ordinal)))
                start.Environment[pair.Key.Replace(":","__")]=pair.Value;
            using var api=Process.Start(start) ?? throw new InvalidOperationException("API did not start.");
            try
            {
                using var http=new HttpClient(new HttpClientHandler
                {
                    UseProxy=false,
                    ServerCertificateCustomValidationCallback=(message,cert,_,_) =>
                        message.RequestUri?.Host=="127.0.0.1" && cert?.Subject.Contains("CN=localhost",StringComparison.Ordinal)==true
                });
                var baseUrl=$"https://127.0.0.1:{port}";
                var ready=false;
                for(var poll=0;poll<40;poll++)
                {
                    try { using var check=await http.GetAsync(baseUrl+"/health/live"); ready=check.IsSuccessStatusCode; if(ready) break; }
                    catch(HttpRequestException) { }
                    await Task.Delay(150);
                }
                if(!ready) throw new InvalidOperationException("HTTPS API was not ready.");
                using var post=new HttpRequestMessage(HttpMethod.Post,baseUrl+"/api/v1/internal/text-admissions")
                { Content=JsonContent.Create(request) };
                post.Headers.Authorization=new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer",secret);
                post.Headers.Add("Idempotency-Key","valid");
                using var response=await http.SendAsync(post);
                if(response.StatusCode!=HttpStatusCode.OK) throw new InvalidOperationException("HTTPS API replay failed.");
                using var unauthorized=await http.PostAsJsonAsync(baseUrl+"/api/v1/internal/text-admissions",request);
                if(unauthorized.StatusCode!=HttpStatusCode.Unauthorized)
                    throw new InvalidOperationException("HTTPS API accepted an unauthenticated request.");
                using var legacy=await http.PostAsJsonAsync(baseUrl+"/api/v1/internal/admissions",new { });
                if(legacy.StatusCode!=HttpStatusCode.NotFound)
                    throw new InvalidOperationException("Legacy parts endpoint is unexpectedly exposed.");
            }
            finally { if(!api.HasExited) { api.Kill(true); await api.WaitForExitAsync(); } }
        }
        if(await CallAsync("ucs2",request with { Text=new string('ش',71) })!=200)
            throw new InvalidOperationException("UCS-2 text admission failed.");
        await using(var verify=new SqlCommand("""
            SELECT COUNT(*) AS Submissions,
              (SELECT COUNT(*) FROM messaging.Parts p JOIN messaging.Messages m ON m.Id=p.MessageId
                JOIN messaging.Submissions s ON s.Id=m.SubmissionId WHERE s.CustomerId=@customer) AS Parts,
              (SELECT COUNT(*) FROM messaging.Parts p JOIN messaging.Messages m ON m.Id=p.MessageId
                JOIN messaging.Submissions s ON s.Id=m.SubmissionId WHERE s.CustomerId=@customer
                AND p.ConcatReference IS NOT NULL AND p.ConcatTotal=2 AND p.ConcatIndex=p.Ordinal
                AND m.Sender='TestSender') AS Metadata,
              (SELECT AvailableMinor FROM customer.AdmissionCredit WHERE CustomerId=@customer) AS Credit
            FROM messaging.Submissions WHERE CustomerId=@customer;
            """,db))
        {
            verify.Parameters.Add("@customer",SqlDbType.BigInt).Value=customer;
            await using var row=await verify.ExecuteReaderAsync();
            if(!await row.ReadAsync() || row.GetInt32(0)!=2 || row.GetInt32(1)!=4
                || row.GetInt32(2)!=4 || row.GetInt64(3)!=960)
                throw new InvalidOperationException("Parts, concatenation metadata or reserved credit differ.");
        }
        await using var revoke=new SqlCommand("UPDATE customer.RecipientConsents SET RevokedAt=SYSUTCDATETIME() WHERE CustomerId=@customer;",db);
        revoke.Parameters.Add("@customer",SqlDbType.BigInt).Value=customer;
        await revoke.ExecuteNonQueryAsync();
        if(await CallAsync("valid",request)!=200 || await CallAsync("revoked-new",request)!=422)
            throw new InvalidOperationException("Consent revocation or replay failed.");
        Console.WriteLine("TX01_TEXT_API_SQL_SEGMENTS_SENDER_CONSENT_REPLAY_REVOCATION_PASSED");
    }
}
