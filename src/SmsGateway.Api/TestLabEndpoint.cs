using System.Net.Http.Json;
using Microsoft.Data.SqlClient;
using RabbitMQ.Client;

namespace SmsGateway.Api;

internal static class TestLabEndpoint
{
    private sealed record SimulatorStats(string Name, long Received, long Sent, int Remaining, long Failed, long Rejected);
    private sealed record SimulatorReport(string Name, string Endpoint, int ConfiguredTps, int Priority,
        string State, SimulatorStats? Stats);

    internal static async Task<IResult> Status(HttpContext context, IConfiguration configuration,
        TestLabRedisProbe redisProbe, TestLabRunManager runManager, IHttpClientFactory clients, CancellationToken token)
    {
        if (!context.Request.IsHttps || !context.Request.Host.Host.Equals("localhost", StringComparison.OrdinalIgnoreCase)
            || !context.RequestServices.GetRequiredService<IHostEnvironment>().IsDevelopment()
            || !configuration.GetValue<bool>("TestLab:Enabled")) return Results.NotFound();
        if (!TrustedClientAuthentication.IsAuthorized(context, configuration.GetSection("TestLab:TrustedClient")))
            return Results.Unauthorized();

        var counts = new Dictionary<string, long>();
        var sqlState = "NOT_CONFIGURED";
        var connectionString = configuration.GetConnectionString("SmsGateway");
        if (!string.IsNullOrWhiteSpace(connectionString))
        {
            sqlState = "UNAVAILABLE";
            try
            {
                await using var db = new SqlConnection(connectionString);
                await db.OpenAsync(token);
                await using var query = new SqlCommand("""
                    SELECT
                      (SELECT COUNT_BIG(*) FROM integration.OutboxEvents WHERE PublishedAt IS NULL),
                      (SELECT COUNT_BIG(*) FROM messaging.DispatchClaims WHERE ExpiresAt > SYSUTCDATETIME()),
                      (SELECT COUNT_BIG(*) FROM integration.InboundReceipts WHERE ProcessingState = 'PendingCorrelation'),
                      (SELECT COUNT_BIG(*) FROM messaging.SendAttempts WHERE IntentRecordedAt > DATEADD(minute,-1,SYSUTCDATETIME())),
                      (SELECT COUNT_BIG(*) FROM messaging.SubmitResults WHERE RecordedAt > DATEADD(minute,-1,SYSUTCDATETIME())),
                      (SELECT COUNT_BIG(*) FROM customer.SettlementJobs WHERE CompletedAt IS NULL AND NextAttemptAt <= SYSUTCDATETIME())
                    """, db) { CommandTimeout = 3 };
                await using var row = await query.ExecuteReaderAsync(token);
                if (await row.ReadAsync(token))
                {
                    counts["sqlOutboxPending"] = row.GetInt64(0);
                    counts["dispatchInFlight"] = row.GetInt64(1);
                    counts["dlrPendingCorrelation"] = row.GetInt64(2);
                    counts["attemptsLastMinute"] = row.GetInt64(3);
                    counts["submitResultsLastMinute"] = row.GetInt64(4);
                    counts["settlementPending"] = row.GetInt64(5);
                    sqlState = "OK";
                }
            }
            catch (Exception error) when (error is SqlException or InvalidOperationException or TimeoutException)
            { }
        }

        var redisState = await redisProbe.StatusAsync(token);

        var rabbitState = "NOT_CONFIGURED";
        var broker = configuration.GetSection("TestLab:Rabbit");
        if (!broker.GetValue<bool>("Enabled")) broker = configuration.GetSection("DlrProcessing");
        if ((broker.GetValue<bool>("Enabled") || configuration.GetValue<bool>("TestLab:Rabbit:Enabled"))
            && !string.IsNullOrWhiteSpace(broker["Host"]))
        {
            rabbitState = "UNAVAILABLE";
            try
            {
                var factory = new ConnectionFactory
                {
                    HostName = broker["Host"]!, Port = broker.GetValue("Port", 5672),
                    VirtualHost = broker["VirtualHost"] ?? "/", UserName = broker["User"] ?? "guest",
                    Password = broker["Password"] ?? "guest", AutomaticRecoveryEnabled = false,
                    RequestedConnectionTimeout = TimeSpan.FromSeconds(2)
                };
                await using var connection = await factory.CreateConnectionAsync(token);
                rabbitState = connection.IsOpen ? "OK" : "UNAVAILABLE";
            }
            catch (Exception error) when (error is RabbitMQ.Client.Exceptions.RabbitMQClientException or IOException or TimeoutException)
            { }
        }

        var simulatorResults = new List<SimulatorReport>();
        var routes = configuration.GetSection("DispatchScheduling:Routes").Get<SimulatorRoute[]>() ?? [];
        var simulators = routes.Select(route => new TestLabSimulatorProfile(route.Name, route.Endpoint, route.Tps, route.Priority, route.Token))
            .Concat(configuration.GetSection("TestLab:Simulators").Get<TestLabSimulatorProfile[]>() ?? [])
            .Where(simulator => simulator.Endpoint is { IsAbsoluteUri: true }
                && simulator.Endpoint.Host is "127.0.0.1" or "[::1]")
            .DistinctBy(simulator => simulator.Endpoint.GetLeftPart(UriPartial.Authority), StringComparer.OrdinalIgnoreCase)
            .Take(32).ToArray();
        using (var http = clients.CreateClient("test-lab-simulators"))
        {
            foreach (var simulator in simulators)
            {
                var state = "UNAVAILABLE";
                SimulatorStats? stats = null;
                try
                {
                    using var response = await http.GetAsync(new Uri(simulator.Endpoint, "/stats"), token);
                    if (response.IsSuccessStatusCode)
                    {
                        stats = await response.Content.ReadFromJsonAsync<SimulatorStats>(token);
                        state = stats?.Name == simulator.Name ? "OK" : "IDENTITY_MISMATCH";
                    }
                }
                catch (Exception error) when (!token.IsCancellationRequested && error is HttpRequestException or OperationCanceledException or System.Text.Json.JsonException or IOException)
                { }
                simulatorResults.Add(new SimulatorReport(simulator.Name,
                    simulator.Endpoint.GetLeftPart(UriPartial.Authority), simulator.Tps, simulator.Priority, state, stats));
            }
        }

        var architecture = new List<object>
        {
            new { id = "central-api", name = "Central API", state = "RESPONDING", evidence = "پاسخ همین درخواست" },
            new { id = "test-run", name = "TestRun ایزوله", state = configuration.GetValue<bool>("TestLab:TestRuns:Enabled") ? runManager.State : "NOT_CONFIGURED", evidence = "وضعیت واقعی فرایند آزمون؛ جزئیات در کنترل TestRun" },
            new { id = "smpp-test-lab", name = "SMPP Test Lab", state = configuration.GetValue<bool>("TestLab:Smpp:Enabled") ? "DEVELOPMENT_ENABLED" : "NOT_CONFIGURED", evidence = "کانال نسخه‌دار؛ مقصد فقط از allowlist محلی انتخاب می‌شود؛ وضعیت اجرای هر Run از SQL خوانده می‌شود" },
            new { id = "admission", name = "پذیرش پیام", state = "NOT_SAMPLED", evidence = "شواهد هر پذیرش با شناسهٔ آن در بخش ردیابی دیده می‌شود" },
            new { id = "sql", name = "SQL Admission / Outbox", state = sqlState, evidence = "نمونه‌برداری خواندنی SQL" },
            new { id = "rabbit-streams", name = "RabbitMQ Streams", state = "NOT_AVAILABLE", evidence = "offset و نرخ Stream خوانده نمی‌شود" },
            new { id = "redis", name = "Redis", state = redisState, evidence = "فقط PING؛ عمق صف خوانده نمی‌شود" },
            new { id = "scheduler", name = "Scheduler", state = configuration.GetValue<bool>("DispatchScheduling:Enabled") ? "CONFIGURED" : "NOT_CONFIGURED", evidence = "وضعیت runtime مستقل در دسترس نیست" },
            new { id = "dispatch", name = "Dispatch", state = routes.Length > 0 ? "CONFIGURED" : "NOT_CONFIGURED", evidence = "وجود route در پیکربندی" }
        };
        architecture.AddRange(simulatorResults.Select(simulator => (object)new
        {
            id = $"simulator-{simulator.Name}", name = simulator.Name, state = simulator.State,
            evidence = $"GET /stats؛ TPS تنظیم‌شده {simulator.ConfiguredTps}"
        }));
        architecture.AddRange([
            new { id = "dlr-quorum", name = "DLR Quorum Queue", state = "NOT_AVAILABLE", evidence = "عمق صف و consumer خوانده نمی‌شود" },
            new { id = "delivery", name = "Delivery Processor", state = configuration.GetValue<bool>("DlrProcessing:Enabled") ? "CONFIGURED" : "NOT_CONFIGURED", evidence = "پیکربندی؛ نه شمارندهٔ پردازش" },
            new { id = "financial", name = "Settlement / Finance", state = sqlState, evidence = counts.TryGetValue("settlementPending", out var pending) ? $"موعد تسویهٔ باز: {pending}" : "شمارنده در دسترس نیست" }
        ]);

        return Results.Ok(new
        {
            sampledAtUtc = DateTimeOffset.UtcNow,
            environment = "Development",
            sql = sqlState,
            redis = redisState,
            rabbitMq = rabbitState,
            queues = counts,
            simulators = simulatorResults,
            architecture,
            support = new { simulatorManagement = "VERSIONED_HTTP",
                messageTrace = configuration.GetValue<bool>("TestLab:Messages:Enabled") ? "DEVELOPMENT_ENABLED" : "NOT_CONFIGURED",
                smppChannelManagement = configuration.GetValue<bool>("TestLab:Smpp:Enabled") ? "VERSIONED_SQL_API_ONLY" : "NOT_CONFIGURED",
                smppTestTrace = configuration.GetValue<bool>("TestLab:Smpp:Enabled") ? "SQL_AND_QUORUM" : "NOT_CONFIGURED",
                testRuns = configuration.GetValue<bool>("TestLab:TestRuns:Enabled") ? "BOUNDED_LOCAL" : "NOT_CONFIGURED",
                rabbitQueueDepths = "NOT_AVAILABLE", redisQueueDepths = "NOT_AVAILABLE", performanceMetrics = "NOT_AVAILABLE" }
        });
    }
}
