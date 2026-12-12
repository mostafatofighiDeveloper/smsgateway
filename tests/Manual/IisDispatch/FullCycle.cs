using System.Data;
using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;
using RabbitMQ.Stream.Client;
using SmsGateway.Api;
using SmsGateway.Application;
using SmsGateway.Domain;
using SmsGateway.Infrastructure;
using StackExchange.Redis;

internal sealed class FullCycle(string connection, SqlConnection db, Guid owner, string user,
    string password, CancellationToken token, Guid? publisherScope = null, int labParts = 0,
    Profile? hostedSimulator = null, bool failedHostedDlr = false, string? hostedDlrQueue = null,
    bool interactiveLab = false, bool managedLab = false)
{
    private readonly Guid scope = publisherScope ?? Guid.Parse(Environment.GetEnvironmentVariable("CYCLE_SCOPE")!);
    public long Customer => customer;
    private readonly string producer = $"cycle-{owner:N}";
    private readonly SqlPartScheduler scheduler = new(connection);
    private long customer;
    private long submission;
    private int PartCount => labParts == 0 ? 3 : labParts;
    private const string Redis = "127.0.0.1:16380";

    private static void Require(bool ok, string step)
    {
        if (!ok) throw new InvalidOperationException(step);
    }

    public async Task<List<long>> AdmitAndPublishAsync(bool deferSchedule = false)
    {
        Require(new SqlConnectionStringBuilder(connection).DataSource.Equals(@".\MainServer", StringComparison.OrdinalIgnoreCase),
            "Only local development SQL is supported.");
        await using var seed = new SqlCommand("""
            SET XACT_ABORT ON; BEGIN TRAN;
            INSERT customer.Tenants(Code,DisplayName) VALUES(@name,'Full cycle');
            DECLARE @tenant bigint=SCOPE_IDENTITY();
            INSERT customer.Customers(TenantId,Code) VALUES(@tenant,@name);
            DECLARE @c bigint=SCOPE_IDENTITY();
            INSERT customer.AdmissionCredit VALUES(@c,'IRR',1000);
            INSERT customer.SettlementPolicies VALUES(1000000000 + @c,'Accepted');
            INSERT messaging.DispatchOwners VALUES(@c,@owner,1);
            INSERT integration.StreamProducers VALUES(@name,@name,1);
            INSERT integration.StreamPublisherAuthorities(ProducerName,StreamName,VirtualHost,ScopeId,Generation)
                VALUES(@name,@name,'/',@scope,1);
            INSERT integration.StreamIncarnations(ProducerName,Incarnation) VALUES(@name,@scope);
            INSERT integration.StreamRelayBudgets(Incarnation,Capacity,ReplayAllowance) VALUES(@scope,100,3);
            INSERT integration.AdmissionPublisherRoutes(CustomerId,ProducerName) VALUES(@c,@name);
            INSERT customer.AuthorizedSenders(CustomerId,Sender,ValidFrom,EvidenceId)
                VALUES(@c,'Cycle',DATEADD(day,-1,SYSUTCDATETIME()),NEWID());
            INSERT customer.RecipientConsents(CustomerId,Recipient,GrantedAt,EvidenceId)
                VALUES(@c,'+12025550123',SYSUTCDATETIME(),NEWID());
            INSERT customer.AdmissionRefundProfiles VALUES(@c,@clientScope,'Transactional',1,1);
            COMMIT; SELECT @c;
            """, db);
        seed.Parameters.AddWithValue("@name", producer);
        seed.Parameters.AddWithValue("@owner", owner);
        seed.Parameters.AddWithValue("@scope", scope);
        seed.Parameters.AddWithValue("@clientScope", labParts == 0 ? "cycle" : "test-lab");
        customer = (long)(await seed.ExecuteScalarAsync(token))!;
        if (hostedSimulator is not null)
        {
            await RunHostedLabAsync(hostedSimulator);
            return [];
        }
        await AdmitAsync();
        await using var read = Query("""
            SELECT p.Id FROM messaging.Parts p JOIN messaging.Messages m ON m.Id=p.MessageId
            JOIN messaging.AdmissionReservations r ON r.SubmissionId=m.SubmissionId
            JOIN customer.RefundPartScopes f ON f.PartId=p.Id
            WHERE m.SubmissionId=@s AND r.TotalMinor=10*@parts
              AND ((@parts=1 AND p.ConcatTotal IS NULL) OR (p.ConcatTotal=@parts AND p.ConcatIndex=p.Ordinal))
              AND (SELECT AvailableMinor FROM customer.AdmissionCredit WHERE CustomerId=@c)=1000-10*@parts
            ORDER BY p.Ordinal
            """);
        var parts = new List<long>();
        await using (var rows = await read.ExecuteReaderAsync(token))
            while (await rows.ReadAsync(token)) parts.Add(rows.GetInt64(0));
        Require(parts.Count == PartCount, "Missing parts, scope or reservation.");
        Console.WriteLine($"submission={submission} customer={customer} parts={string.Join(',', parts)} reserved={PartCount * 10}");
        await PublishAsync(!deferSchedule);
        if (deferSchedule) return parts;
        var due = DateTime.UtcNow.AddSeconds(2);
        foreach (var id in parts) await scheduler.ScheduleAsync(customer, id, due, due.AddMinutes(2), token);
        Require((await DueAsync()).Count == 0, "Early dispatch.");
        await Task.Delay(TimeSpan.FromSeconds(2.2), token);
        Require((await DueAsync()).SequenceEqual(parts), "Missing scheduled parts.");
        return parts;
    }

    private SqlCommand Query(string sql)
    {
        var cmd = new SqlCommand(sql, db);
        cmd.Parameters.AddWithValue("@s", submission);
        cmd.Parameters.AddWithValue("@c", customer);
        cmd.Parameters.AddWithValue("@parts", PartCount);
        return cmd;
    }

    private Task<IReadOnlyList<long>> DueAsync() => scheduler.ReadDueAsync(customer, owner, 1, 10, token);

    private async Task AdmitAsync()
    {
        if (labParts != 0)
        {
            await WithPanelAsync(async (http, form) =>
            {
                form["payload"] = JsonSerializer.Serialize(new { key = Guid.NewGuid(), text = new string('A', 480) });
                await PanelPostAsync(http, "submit", form, System.Net.HttpStatusCode.UnprocessableEntity);
                var payload = JsonSerializer.Serialize(new { key = Guid.NewGuid(), text = new string('A', labParts == 1 ? 12 : 330) });
                form["payload"] = payload;
                foreach (var replay in new[] { false, true })
                {
                    var value = await PanelPostAsync(http, "submit", form);
                    var id = value.GetProperty("submissionId").GetInt64();
                    Require(value.GetProperty("isReplay").GetBoolean() == replay && (!replay || id == submission)
                        && value.GetProperty("parts").GetInt32() == labParts, "Panel admission or replay failed.");
                    submission = id;
                }
            });
            return;
        }
        var secret = Convert.ToHexString(RandomNumberGenerator.GetBytes(32));
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("https://127.0.0.1:0");
        var client = builder.Configuration.GetSection("Admission:TrustedClient");
        client["Sha256"] = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(secret)));
        client["ExpiresAt"] = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O");
        client["CustomerId"] = customer.ToString();
        client["UnitPriceMinor"] = "10";
        client["PolicyVersionId"] = (1000000000 + customer).ToString();
        client["Scope"] = "cycle";
        client["Currency"] = "IRR";
        builder.Configuration["ConnectionStrings:SmsGateway"] = connection;
        await using var api = builder.Build();
        Delegate handler = TextAdmissionEndpoint.Handle;
        api.MapPost("/api/v1/internal/text-admissions", handler);
        await api.StartAsync(token);
        using var http = new HttpClient(new HttpClientHandler
        {
            UseProxy = false, AllowAutoRedirect = false,
            ServerCertificateCustomValidationCallback = (request, cert, _, _) =>
                request.RequestUri?.Host == "127.0.0.1" && cert?.Subject == "CN=localhost"
        });
        http.DefaultRequestHeaders.Authorization = new("Bearer", secret);
        http.DefaultRequestHeaders.Add("Idempotency-Key", producer);
        var body = new TextAdmissionRequest("+12025550123", "Cycle", new string('A', 330));
        foreach (var replay in new[] { false, true })
        {
            using var response = await http.PostAsJsonAsync(api.Urls.Single() + "/api/v1/internal/text-admissions", body, token);
            response.EnsureSuccessStatusCode();
            var value = await response.Content.ReadFromJsonAsync<JsonElement>(token);
            var id = value.GetProperty("submissionId").GetInt64();
            Require(value.GetProperty("isReplay").GetBoolean() == replay && (!replay || id == submission), "API replay failed.");
            submission = id;
        }
        await api.StopAsync(token);
    }

    private async Task WithPanelAsync(Func<HttpClient, Dictionary<string,string>, Task> action, Profile? simulator = null)
    {
        var secret = managedLab ? Environment.GetEnvironmentVariable("CYCLE_CREDENTIAL")
            ?? throw new InvalidOperationException("Missing managed credential.")
            : Convert.ToHexString(RandomNumberGenerator.GetBytes(32));
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.WebHost.UseUrls(interactiveLab ? "https://localhost:7211" : "https://localhost:7213");
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["ConnectionStrings:SmsGateway"] = connection, ["TestLab:Enabled"] = "true",
            ["TestLab:TrustedClient:Sha256"] = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(secret))),
            ["TestLab:TrustedClient:ExpiresAt"] = DateTimeOffset.UtcNow.AddMinutes(2).ToString("O"),
            ["TestLab:Messages:Enabled"] = "true", ["TestLab:Messages:CustomerId"] = customer.ToString(),
            ["TestLab:Messages:UnitPriceMinor"] = "10", ["TestLab:Messages:Currency"] = "IRR",
            ["TestLab:Messages:Scope"] = "test-lab", ["TestLab:Messages:PolicyVersionId"] = (1000000000 + customer).ToString(),
            ["TestLab:Messages:MaxAccepted"] = managedLab ? "5" : "0",
            ["DispatchScheduling:Enabled"] = "true", ["DispatchScheduling:CustomerId"] = customer.ToString(),
            ["DispatchScheduling:Endpoint"] = "http://127.0.0.1:5221/submit"
        });
        if (simulator is not null)
        {
            builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["DispatchScheduling:OwnerId"] = owner.ToString(), ["DispatchScheduling:Epoch"] = "1",
                ["DispatchScheduling:ProviderAccountId"] = customer.ToString(),
                ["DispatchScheduling:ProviderAccount"] = simulator.Name, ["DispatchScheduling:Token"] = simulator.SubmitToken,
                ["DispatchScheduling:BatchSize"] = "3", ["DispatchScheduling:PollMilliseconds"] = "250",
                ["DispatchScheduling:Redis"] = Redis, ["DispatchScheduling:ProviderTps"] = "2",
                ["Settlement:Enabled"] = "true", ["Settlement:CustomerId"] = customer.ToString(),
                ["Tx02:Enabled"] = "true", ["Tx02:Host"] = "127.0.0.1", ["Tx02:Port"] = "15552",
                ["Tx02:UseLoopbackAddressResolver"] = "true", ["Tx02:User"] = user, ["Tx02:Password"] = password,
                ["Tx02:VirtualHost"] = "/", ["Tx02:ProducerName"] = producer
            });
            builder.Services.AddTx02Relay(builder.Configuration);
            builder.Services.AddDispatchScheduling(builder.Configuration);
            builder.Services.AddSettlement(builder.Configuration);
        }
        await using var api = builder.Build();
        api.MapTestLabMessages();
        await api.StartAsync(token);
        using var http = new HttpClient(new HttpClientHandler { UseProxy = false, AllowAutoRedirect = false });
        var page = await http.GetStringAsync($"https://localhost:{(interactiveLab ? 7212 : 7214)}/Admin/TestLab", token);
        var csrf = System.Text.RegularExpressions.Regex.Match(page,
            "name=\"__RequestVerificationToken\" type=\"hidden\" value=\"([^\"]+)\"").Groups[1].Value;
        Require(csrf.Length > 0 && page.Contains("messageForm", StringComparison.Ordinal), "Panel form missing.");
        if (interactiveLab) Console.WriteLine($"TEST_LAB_INTERACTIVE_READY credential={secret} customer={customer}");
        if (managedLab) Console.WriteLine($"TEST_LAB_MANAGED_READY customer={customer}");
        await action(http, new() { ["credential"] = secret, ["__RequestVerificationToken"] = csrf });
        await api.StopAsync(token);
    }

    private async Task<JsonElement> PanelPostAsync(HttpClient http, string path, Dictionary<string,string> form,
        HttpStatusCode expected = HttpStatusCode.OK)
    {
        using var body = new FormUrlEncodedContent(form);
        using var response = await http.PostAsync($"https://localhost:{(interactiveLab ? 7212 : 7214)}/Admin/TestLab/messages/{path}", body, token);
        Require(response.StatusCode == expected, $"Panel {path} returned {(int)response.StatusCode}, expected {(int)expected}.");
        if (expected == HttpStatusCode.NotFound) return default;
        return await response.Content.ReadFromJsonAsync<JsonElement>(token);
    }

    private async Task<StreamSystemConfig> PrepareStreamAsync()
    {
        var endpoint = new IPEndPoint(IPAddress.Loopback, 15552);
        var config = new StreamSystemConfig { Endpoints = [endpoint], UserName = user, Password = password,
            AddressResolver = new AddressResolver(endpoint) };
        var system = await StreamSystem.Create(config);
        try
        {
            await system.CreateStream(new StreamSpec(producer));
            var confirmed = new TaskCompletionSource<Confirmation>(TaskCreationOptions.RunContinuationsAsynchronously);
            var writer = await system.CreateRawProducer(new RawProducerConfig(producer)
            {
                ConfirmHandler = result => confirmed.TrySetResult(result)
            });
            try
            {
                await writer.Send(1, new Message(StreamEventPositionReader.EncodeIncarnationMarker(scope)));
                Require((await confirmed.Task.WaitAsync(token)).Code == ResponseCode.Ok, "Marker unconfirmed.");
            }
            finally { await writer.Close(); }
        }
        finally { await system.Close(); }
        return config;
    }

    private async Task PublishAsync(bool injectCut)
    {
        var endpoint = new IPEndPoint(IPAddress.Loopback, 15552);
        var config = await PrepareStreamAsync();

        var pending = new SqlPendingOutbox(connection, producer);
        var store = new SqlPublicationStore(connection);
        var id = (await pending.ReadPendingIdsAsync(2, token)).Single();
        PublishOutboxEvent Publisher(StreamSystemConfig broker) => new(store, new RabbitConfirmedJournal(producer,
            broker, new SqlPublishingIdStore(connection), new SqlStreamPublisherAuthorityStore(connection),
            new SqlStreamRelayBudget(connection)));
        if (injectCut)
        await using (var proxy = new ConfirmationCutRelay(endpoint))
        {
            try
            {
                await Publisher(config with { Endpoints = [proxy.Endpoint], AddressResolver = new AddressResolver(proxy.Endpoint) })
                    .ExecuteAsync(id, token);
                throw new InvalidOperationException("Lost confirmation was recorded.");
            }
            catch (Exception ex) when (ex is IOException or TimeoutException && proxy.Cut.IsCompletedSuccessfully) { }
        }
        Require(await store.ReadPendingAsync(id, token) != null && (await DueAsync()).Count == 0, "Unconfirmed dispatch.");
        var pump = new OutboxPump(pending, Publisher(config));
        Require(await pump.RunOnceAsync(2, token) == 1 && await pump.RunOnceAsync(2, token) == 0, "Relay replay failed.");
        Console.WriteLine($"event={id} RabbitMQ confirmed (cut={injectCut})");
    }

    private async Task RunHostedLabAsync(Profile simulator)
    {
        Require(simulator.Port == 5221 && simulator.GatewayPort == 5224, "Unexpected hosted fixture endpoint.");
        await PrepareStreamAsync();
        await using (var enable = Query("INSERT customer.AutomaticSettlementPolicies VALUES (1000000000 + @c);"))
            await enable.ExecuteNonQueryAsync(token);
        try { await ExerciseHostedLabAsync(simulator); }
        finally
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            await using var cleanup = Query("DELETE customer.AutomaticSettlementPolicies WHERE PolicyVersionId=1000000000 + @c;");
            await cleanup.ExecuteNonQueryAsync(timeout.Token);
        }
    }

    private async Task ExerciseHostedLabAsync(Profile simulator)
    {
        await WithPanelAsync(async (http, form) =>
        {
            var completed = 0;
            var stopFile = managedLab ? Environment.GetEnvironmentVariable("CYCLE_STOP_FILE")
                ?? throw new InvalidOperationException("Missing managed stop file.") : null;
            while (true)
            {
            if (interactiveLab || managedLab)
            {
                var until = DateTime.UtcNow.AddSeconds(managedLab ? 900 : 90);
                while (true)
                {
                    await using var find = Query("""
                        SELECT TOP(1) s.Id FROM messaging.Submissions s
                        JOIN messaging.IdempotencyClaims k ON k.SubmissionId=s.Id AND k.CustomerId=@c
                        WHERE s.CustomerId=@c AND s.Id>@last AND k.ClientScope='test-lab' AND k.[Key] LIKE 'lab-%'
                        ORDER BY s.Id;
                        """);
                    find.Parameters.Add("@last", SqlDbType.BigInt).Value = submission;
                    var value = await find.ExecuteScalarAsync(token);
                    if (value is long id) { submission = id; break; }
                    if (managedLab && (File.Exists(stopFile) || completed >= 5)) return;
                    Require(DateTime.UtcNow < until, "No message was submitted from the open panel.");
                    await Task.Delay(500, token);
                }
            }
            else
            {
                form["payload"] = JsonSerializer.Serialize(new { key = Guid.NewGuid(), text = new string('A', labParts == 1 ? 12 : 330) });
                var admitted = await PanelPostAsync(http, "submit", form);
                submission = admitted.GetProperty("submissionId").GetInt64();
                Require(!admitted.GetProperty("isReplay").GetBoolean() && admitted.GetProperty("parts").GetInt32() == labParts,
                    "Unexpected hosted admission.");
                var replay = await PanelPostAsync(http, "submit", form);
                Require(replay.GetProperty("isReplay").GetBoolean() && replay.GetProperty("submissionId").GetInt64() == submission,
                    "Hosted replay changed identity.");
            }

            var deadline = DateTime.UtcNow.AddSeconds(55);
            JsonElement trace;
            while (true)
            {
                trace = await PanelPostAsync(http, $"{submission}/trace", form);
                var parts = trace.GetProperty("parts").EnumerateArray().ToArray();
                if (parts.Length == labParts && parts.All(p => p.TryGetProperty("capturedMinor", out _)
                    && p.TryGetProperty("receiptId", out _)
                    && p.GetProperty("delivery").GetString() == (failedHostedDlr ? "Failed" : "Delivered"))) break;
                Require(DateTime.UtcNow < deadline, $"Hosted workers did not finish: {trace}");
                await Task.Delay(750, token);
            }
            Require(trace.GetProperty("reservedMinor").GetInt32() == 10 * labParts
                && trace.TryGetProperty("publishedAtUtc", out _), "Missing admission or publication evidence.");
            foreach (var part in trace.GetProperty("parts").EnumerateArray())
            {
                var attempts = part.GetProperty("attempts");
                Require(attempts.GetArrayLength() == 1 && attempts[0].GetProperty("submitOutcome").GetString() == "Accepted"
                    && attempts[0].GetProperty("provider").GetString() == simulator.Name
                    && part.GetProperty("delivery").GetString() == (failedHostedDlr ? "Failed" : "Delivered")
                    && part.GetProperty("capturedMinor").GetInt32() == 10
                    && (!part.TryGetProperty("refunds", out var refunds) || refunds.GetArrayLength() == 0),
                    "Unexpected hosted part evidence.");
            }
            await using var verify = Query("""
                SELECT COUNT(*) FROM integration.PublicationConfirmations c
                JOIN integration.OutboxEvents o ON o.EventId=c.EventId AND o.PublishedAt=c.ConfirmedAt
                WHERE o.SubmissionId=@s;
                SELECT COUNT(*) FROM customer.AdmissionCapturePostings c
                JOIN customer.SettlementJobs j ON j.EvidenceId=c.EvidenceId AND j.CompletedAt IS NOT NULL
                WHERE c.SubmissionId=@s AND c.OperationId=c.EvidenceId;
                SELECT AvailableMinor FROM customer.AdmissionCredit WHERE CustomerId=@c;
                """);
            for (var retry = 0; ; retry++)
            {
                await using var rows = await verify.ExecuteReaderAsync(token);
                Require(await rows.ReadAsync(token) && rows.GetInt32(0) == 1, "Missing matching broker confirmation.");
                await rows.NextResultAsync(token);
                await rows.ReadAsync(token);
                if (rows.GetInt32(0) == labParts)
                {
                    await rows.NextResultAsync(token);
                    Require(await rows.ReadAsync(token) && rows.GetInt64(0) == 1000 - 10 * labParts * (completed + 1), "Unexpected available balance.");
                    break;
                }
                Require(retry < 20, "Settlement jobs were not completed.");
                await rows.CloseAsync();
                await Task.Delay(250, token);
            }
            using var stats = await http.GetAsync($"http://127.0.0.1:{simulator.Port}/stats", token);
            var counts = await stats.Content.ReadFromJsonAsync<JsonElement>(token);
            Require(counts.GetProperty("received").GetInt64() == labParts * (completed + 1), "Unexpected simulator submission count.");
            if (failedHostedDlr) await VerifyFailedDlrAndRefundAsync(http, form, trace, simulator);
            if (!failedHostedDlr)
                Console.WriteLine($"TEST_LAB_HOSTED_PASS submission={submission} parts={labParts} captured={labParts * 10} available={1000 - labParts * 10 * (completed + 1)}");
            completed++;
            if (!managedLab) return;
            }
        }, simulator);
    }

    private async Task VerifyFailedDlrAndRefundAsync(HttpClient http, Dictionary<string,string> form,
        JsonElement initialTrace, Profile simulator)
    {
        var part = initialTrace.GetProperty("parts")[0];
        var partId = part.GetProperty("partId").GetInt64();
        var receiptId = part.GetProperty("receiptId").GetGuid();
        await using var read = Query("SELECT ProviderAccount, RawPayload, ReceivedAt FROM integration.InboundReceipts WHERE ReceiptId=@receipt;");
        read.Parameters.Add("@receipt", SqlDbType.UniqueIdentifier).Value = receiptId;
        string provider;
        byte[] raw;
        DateTime received;
        await using (var row = await read.ExecuteReaderAsync(token))
        {
            Require(await row.ReadAsync(token), "Failed DLR receipt missing.");
            provider = row.GetString(0);
            raw = row.GetFieldValue<byte[]>(1);
            received = DateTime.SpecifyKind(row.GetDateTime(2), DateTimeKind.Utc);
        }
        Require(provider == simulator.Name, "Unexpected failed receipt scope.");
        var queue = hostedDlrQueue ?? throw new InvalidOperationException("Missing isolated DLR queue.");
        var broker = new RabbitMQ.Client.ConnectionFactory
        { HostName = "127.0.0.1", Port = 15673, UserName = user, Password = password };
        var duplicateId = Guid.NewGuid();
        await using (var connection = await broker.CreateConnectionAsync(token))
        await using (var ingress = await QuorumDlrIngress.OpenAsync(connection, queue, token))
        {
            await ingress.AcceptAsync(new DlrReceipt(receiptId, provider, raw, received), token);
            await ingress.AcceptAsync(new DlrReceipt(duplicateId, provider, raw, DateTime.UtcNow), token);
        }
        const string reason = "DevelopmentTest";
        var operation = Guid.NewGuid();
        var approver = Guid.NewGuid();
        var refund = new SqlPartRefund(connection);
        await new SqlRefundRules(connection).PublishAsync(customer, approver, 1000000000 + customer,
            simulator.Name, "Transactional", 1, reason, 10000, 10, DateTime.UtcNow.AddMinutes(-1),
            DateTime.UtcNow.AddDays(1), true, null, token);
        await refund.RecordDecisionAsync(customer, partId, operation, 10, reason, Guid.NewGuid(), false, token);
        await refund.RecordDecisionAsync(customer, partId, operation, 10, reason, approver, true, token);
        Require(await refund.RefundAsync(customer, partId, operation, 10, reason, token)
            && !await refund.RefundAsync(customer, partId, operation, 10, reason, token), "Refund replay posted twice.");
        var deadline = DateTime.UtcNow.AddSeconds(15);
        while (true)
        {
            await using var check = Query("""
                SELECT (SELECT COUNT(*) FROM integration.DlrSemanticEvents WHERE PartId=@part),
                       (SELECT COUNT(*) FROM customer.DlrFinancialReviewIntents WHERE PartId=@part),
                       (SELECT COUNT(*) FROM customer.AdmissionCapturePostings WHERE PartId=@part),
                       (SELECT COUNT(*) FROM customer.AdmissionRefundPostings WHERE CaptureOperationId IN
                           (SELECT OperationId FROM customer.AdmissionCapturePostings WHERE PartId=@part)),
                       (SELECT AvailableMinor FROM customer.AdmissionCredit WHERE CustomerId=@c),
                       (SELECT COUNT(*) FROM integration.InboundReceipts WHERE ReceiptId=@duplicate AND ProcessingState='Duplicate');
                """);
            check.Parameters.Add("@part", SqlDbType.BigInt).Value = partId;
            check.Parameters.Add("@duplicate", SqlDbType.UniqueIdentifier).Value = duplicateId;
            await using var row = await check.ExecuteReaderAsync(token);
            Require(await row.ReadAsync(token), "Financial verification missing.");
            var unique = Enumerable.Range(0, 4).All(i => row.GetInt32(i) == 1)
                && row.GetInt64(4) == 1000 && row.GetInt32(5) == 1;
            if (unique) break;
            Require(DateTime.UtcNow < deadline, "DLR replay or financial effects did not settle uniquely.");
            await Task.Delay(250, token);
        }
        var trace = await PanelPostAsync(http, $"{submission}/trace", form);
        var updated = trace.GetProperty("parts")[0];
        Require(updated.GetProperty("delivery").GetString() == "Failed"
            && updated.GetProperty("capturedMinor").GetInt32() == 10
            && updated.GetProperty("refunds").GetArrayLength() == 1,
            "Panel trace did not reflect the failed DLR and single refund.");
        Console.WriteLine($"TEST_LAB_HOSTED_FAILED_DLR_PASS submission={submission} part={partId} receipt={receiptId} captured=10 refunded=10 available=1000");
    }

    private async Task RedisCommandAsync(string action)
    {
        // Only the disposable container created by the runner for this scope.
        var start = new ProcessStartInfo("docker") { UseShellExecute = false, CreateNoWindow = true };
        start.ArgumentList.Add(action);
        start.ArgumentList.Add($"cycle-redis-{scope:N}");
        using var process = Process.Start(start)!;
        await process.WaitForExitAsync(token);
        Require(process.ExitCode == 0, "Redis fault injection failed.");
    }

    public async Task TakeAsync(long part, int provider)
    {
        var due = await DueAsync();
        Require(due[0] == part, "Schedule replay returned unexpected work.");
        using var queue = new RedisReadyQueue(Redis, customer, owner, 1, provider, 1);
        await queue.RebuildAsync(due, token);
        if (provider == 1)
        {
            await RedisCommandAsync("kill");
            try
            {
                await queue.TakeAsync(token);
                throw new InvalidOperationException("Redis outage not observed.");
            }
            catch (Exception ex) when (ex is RedisConnectionException or RedisTimeoutException) { }
            await RedisCommandAsync("start");
            using var recovered = await ConnectionMultiplexer.ConnectAsync(Redis + ",connectRetry=5");
            Require(!await recovered.GetDatabase().KeyExistsAsync($"sms:dispatch:{{1}}:ready:{customer}:{owner:N}:1"),
                "Expected an empty Redis after restart.");
            for (var retry = 0; ; retry++)
            {
                try { await queue.RebuildAsync(await DueAsync(), token); break; }
                catch (RedisConnectionException) when (retry < 50) { await Task.Delay(250, token); }
            }
            Console.WriteLine("Redis outage and SQL rebuild verified");
        }
        Require(await queue.TakeAsync(token) == null, "Cold window granted a permit.");
        await Task.Delay(1100, token);
        Require(await queue.TakeAsync(token) == part, "Wrong queued part.");
        Require(await queue.TakeAsync(token) == null, "TPS exceeded.");
    }

    public async Task SettleAsync(SendAttempt attempt, SubmitResult result, DlrReceipt receipt, bool failed)
    {
        using var payload = JsonDocument.Parse(receipt.RawPayload);
        Require(payload.RootElement.GetProperty("outcome").GetString() == (failed ? "Failed" : "Delivered"),
            "Unexpected DLR outcome.");
        var capture = new SqlPartSettlement(connection);
        var operation = Guid.NewGuid();
        var part = attempt.PartId;
        if (failed)
        {
            // Lose a dedicated SQL session before commit. Recovery must post once.
            var options = new SqlConnectionStringBuilder(connection) { Pooling = false };
            await using var lost = new SqlConnection(options.ConnectionString);
            await lost.OpenAsync(token);
            await using var tx = (SqlTransaction)await lost.BeginTransactionAsync(token);
            await using var cmd = new SqlCommand("messaging.CaptureAcceptedPart", lost, tx)
                { CommandType = CommandType.StoredProcedure };
            cmd.Parameters.AddWithValue("@Operation", operation);
            cmd.Parameters.AddWithValue("@Customer", customer);
            cmd.Parameters.AddWithValue("@Part", part);
            cmd.Parameters.AddWithValue("@Evidence", result.ResultEventId);
            Require(await cmd.ExecuteScalarAsync(token) is true, "No tentative capture.");
            await lost.CloseAsync();
        }
        Task<bool> Capture() => capture.CaptureAsync(customer, part, operation, result.ResultEventId, token);
        Require(await Capture() && !await Capture(), "Capture replay failed.");
        if (!failed) return;
        var refund = new SqlPartRefund(connection);
        const string reason = "DevelopmentTest";
        var approval = Guid.NewGuid();
        var approver = Guid.NewGuid();
        await new SqlRefundRules(connection).PublishAsync(customer, approver, 1000000000 + customer,
            receipt.ProviderAccount, "Transactional", 1, reason, 10000, 10, DateTime.UtcNow.AddMinutes(-1),
            DateTime.UtcNow.AddDays(1), true, null, token);
        await refund.RecordDecisionAsync(customer, part, approval, 10, reason, Guid.NewGuid(), false, token);
        await refund.RecordDecisionAsync(customer, part, approval, 10, reason, approver, true, token);
        Task<bool> Refund() => refund.RefundAsync(customer, part, approval, 10, reason, token);
        Require(await Refund() && !await Refund(), "Refund replay failed.");
    }

    public async Task VerifyAsync()
    {
        Require((await DueAsync()).Count == 0, "Attempted parts became eligible.");
        if (labParts != 0)
        {
            await WithPanelAsync(async (http, form) =>
            {
                var trace = await PanelPostAsync(http, $"{submission}/trace", form);
                await PanelPostAsync(http, $"{long.MaxValue}/trace", form, HttpStatusCode.NotFound);
                var parts = trace.GetProperty("parts").EnumerateArray().ToArray();
                Require(trace.GetProperty("reservedMinor").GetInt32() == 10 * labParts
                    && trace.TryGetProperty("publishedAtUtc", out _) && parts.Length == labParts, "Incomplete admission evidence.");
                Require(parts.All(p => p.GetProperty("attempts").GetArrayLength() == 1
                    && p.GetProperty("attempts")[0].GetProperty("submitOutcome").GetString() == "Accepted"
                    && p.TryGetProperty("receiptId", out _) && p.GetProperty("capturedMinor").GetInt32() == 10),
                    "Missing submit, receipt or capture evidence.");
                Require(parts.Sum(p => p.TryGetProperty("refunds", out var refunds) ? refunds.GetArrayLength() : 0)
                    == (labParts == 3 ? 1 : 0), "Unexpected refund evidence.");
                Require(parts.Select(p => p.GetProperty("delivery").GetString()).SequenceEqual(
                    labParts == 1 ? ["Delivered"] : new[] { "Delivered", "Delivered", "Failed" }),
                    "Unexpected delivery evidence.");
                Console.WriteLine($"TEST_LAB_MESSAGE_PASS submission={submission} parts={parts.Length} captured={parts.Length * 10}");
            });
            return;
        }
        await using var cmd = Query("""
            IF (SELECT COUNT(*) FROM messaging.Submissions WHERE CustomerId=@c) <> 1
              OR (SELECT COUNT(*) FROM messaging.SendAttempts a JOIN messaging.Parts p ON p.Id=a.PartId
                  JOIN messaging.Messages m ON m.Id=p.MessageId WHERE m.SubmissionId=@s) <> 3
              OR (SELECT COUNT(*) FROM customer.AdmissionCapturePostings WHERE SubmissionId=@s) <> 3
              OR (SELECT COUNT(*) FROM customer.AdmissionRefundLedger WHERE SubmissionId=@s) <> 2
              OR (SELECT SUM(AmountMinor) FROM customer.AdmissionCaptureLedger WHERE SubmissionId=@s) <> 0
              OR (SELECT SUM(AmountMinor) FROM customer.AdmissionRefundLedger WHERE SubmissionId=@s) <> 0
              OR ISNULL((SELECT SUM(AmountMinor) FROM customer.AdmissionCaptureLedger
                    WHERE SubmissionId=@s AND AccountKind='Captured'),0) <> 30
              OR ISNULL((SELECT SUM(AmountMinor) FROM customer.AdmissionRefundLedger
                    WHERE SubmissionId=@s AND AccountKind='Available'),0) <> 10
              OR (SELECT AvailableMinor FROM customer.AdmissionCredit WHERE CustomerId=@c) <> 980
                THROW 51000, 'Full-cycle invariants failed', 1;
            """);
        await cmd.ExecuteNonQueryAsync(token);
        Console.WriteLine($"FULL_CYCLE_PASS submission={submission} attempts=3 captured=30 refund=10 available=980");
    }
}
