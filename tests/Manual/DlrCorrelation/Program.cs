using System.Data;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using SmsGateway.Infrastructure;
using SmsGateway.Domain;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using SmsGateway.Api;
using SmsGateway.Application;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using System.Net;
using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Text;

var connectionString = Environment.GetEnvironmentVariable("TX02_SQL_CONNECTION")
    ?? throw new InvalidOperationException("TX02_SQL_CONNECTION is required.");
if (!new SqlConnectionStringBuilder(connectionString).InitialCatalog.Equals("SmsGatewayDB", StringComparison.OrdinalIgnoreCase))
    throw new InvalidOperationException("Only the development SmsGatewayDB is allowed.");
var user = Environment.GetEnvironmentVariable("TX02_RABBIT_USER")
    ?? throw new InvalidOperationException("TX02_RABBIT_USER is required.");
var password = Environment.GetEnvironmentVariable("TX02_RABBIT_PASSWORD")
    ?? throw new InvalidOperationException("TX02_RABBIT_PASSWORD is required.");
var rabbitPort = int.TryParse(Environment.GetEnvironmentVariable("TX02_RABBIT_PORT"), out var configuredPort)
    ? configuredPort : 5672;
using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(90));
var token = limit.Token;
var run = Guid.NewGuid();
var queue = "smsgateway-dlr-correlation-" + run.ToString("N");
var provider = "simulator-" + run.ToString("N");
var external1 = "ext-1-" + run.ToString("N");
var external2 = "ext-2-" + run.ToString("N");
var partIds = new long[6];
var owner = Guid.NewGuid();
var admissionEvent = Guid.NewGuid();
long tenantId = 0, customerId = 0, submissionId = 0, messageId = 0;
await using var sql = new SqlConnection(connectionString);
await sql.OpenAsync(token);
await using (var fixture = new SqlCommand("""
    SET NOCOUNT ON;
    INSERT customer.Tenants(Code, DisplayName) VALUES (@code, N'DLR correlation fixture');
    DECLARE @tenant bigint = SCOPE_IDENTITY();
    INSERT customer.Customers(TenantId, Code) VALUES (@tenant, @code);
    DECLARE @customer bigint = SCOPE_IDENTITY();
    INSERT messaging.Submissions(CustomerId, ReceivedAt) VALUES (@customer, SYSUTCDATETIME());
    DECLARE @submission bigint = SCOPE_IDENTITY();
    INSERT messaging.Messages(SubmissionId, Recipient) VALUES (@submission, '+12025550123');
    DECLARE @message bigint = SCOPE_IDENTITY();
    INSERT messaging.Parts(MessageId, Ordinal, Encoding, Payload)
        SELECT @message, n, 0, 0x41 FROM (VALUES (1),(2),(3),(4),(5),(6)) v(n);
    INSERT messaging.DispatchOwners VALUES (@customer, @owner, 1);
    SELECT @tenant, @customer, @submission, @message, Id
    FROM messaging.Parts WHERE MessageId = @message ORDER BY Ordinal;
    """, sql))
{
    fixture.Parameters.Add("@code", SqlDbType.VarChar, 64).Value = provider;
    fixture.Parameters.Add("@owner", SqlDbType.UniqueIdentifier).Value = owner;
    await using var row = await fixture.ExecuteReaderAsync(token);
    if (!await row.ReadAsync(token)) throw new InvalidOperationException("The DLR fixture was not created.");
    tenantId = row.GetInt64(0); customerId = row.GetInt64(1);
    submissionId = row.GetInt64(2); messageId = row.GetInt64(3);
    for (var index = 0; index < partIds.Length; index++)
    {
        partIds[index] = row.GetInt64(4);
        if (index + 1 < partIds.Length && !await row.ReadAsync(token))
            throw new InvalidOperationException("Missing fixture part.");
    }
}
var factory = new ConnectionFactory { HostName = "127.0.0.1", Port = rabbitPort, UserName = user, Password = password };
await using var broker = await factory.CreateConnectionAsync(token);
await using var setup = await broker.CreateChannelAsync(cancellationToken: token);
await setup.QueueDeclareAsync(queue, durable: true, exclusive: false, autoDelete: false,
    arguments: new Dictionary<string, object?> { ["x-queue-type"] = "quorum" }, cancellationToken: token);
var processor = new SqlDlrProcessor(connectionString);
var results = new SqlSubmitResultStore(connectionString);
try
{
    owner = await DispatchGuardScenario.RunAsync(sql, results, customerId, submissionId, partIds, owner, provider,
        admissionEvent, token);
    var attempts = partIds.Select(part => new SendAttempt(Guid.NewGuid(), part, 1, 2)).ToArray();
    await using var ingress = await QuorumDlrIngress.OpenAsync(broker, queue, token);
    DlrReceipt NewReceipt(string external, string eventId, string outcome)
    {
        var id = Guid.NewGuid();
        return new DlrReceipt(id, provider,
            JsonSerializer.SerializeToUtf8Bytes(new { externalId = external, providerEventId = eventId, outcome }),
            DateTime.UtcNow);
    }
    async Task ConsumeAsync()
    {
        await using var channel = await broker.CreateChannelAsync(cancellationToken: token);
        if (!await new QuorumDlrConsumer(channel, queue, processor).ProcessOneAsync(token))
            throw new InvalidOperationException("The confirmed DLR was not consumed.");
    }
    var early = NewReceipt(external1, "provider-event-1", "Delivered");
    await ingress.AcceptAsync(early, token);
    await ConsumeAsync();
    await RequireAsync(early.ReceiptId, "PendingCorrelation", 0, 0, 0);
    Console.WriteLine("EARLY_DLR_PENDING_NO_EFFECT");

    var simulator = new SimulatedSubmitter(external1);
    var submit = new SubmitResultProcessor(results, simulator);
    await results.ClaimAsync(attempts[0], 1, provider, owner, token);
    var first = await submit.SubmitAsync(attempts[0], 1, provider, owner, token);
    var replay = await submit.SubmitAsync(attempts[0], 1, provider, owner, token);
    if (simulator.Calls != 1 || first.ResultEventId != replay.ResultEventId
        || await results.RecordResultAsync(attempts[0].Id, first, token))
        throw new InvalidOperationException("TX06 durable result insert/replay was incorrect.");
    if (await processor.ReconcileStoredAsync(early.ReceiptId, token) != DlrProcessingState.Linked)
        throw new InvalidOperationException("Early DLR did not reconcile.");
    await RequireAsync(early.ReceiptId, "Linked", 1, 1, 1);
    Console.WriteLine("CORRELATION_REPLAY_LINKED_WITH_ONE_REVIEW_INTENT");

    var duplicate = NewReceipt(external1, "provider-event-1", "Delivered");
    await ingress.AcceptAsync(duplicate, token);
    await ConsumeAsync();
    await RequireAsync(duplicate.ReceiptId, "Duplicate", 1, 1, 1);
    var sameReceiptReplays = await Task.WhenAll(
        processor.StoreAndApplyAsync(duplicate, token), processor.StoreAndApplyAsync(duplicate, token));
    if (sameReceiptReplays.Any(state => state != DlrProcessingState.Duplicate))
        throw new InvalidOperationException("Concurrent duplicate replay changed the receipt state.");
    await RequireAsync(duplicate.ReceiptId, "Duplicate", 1, 1, 1);
    var changedPayload = new DlrReceipt(Guid.NewGuid(), provider,
        JsonSerializer.SerializeToUtf8Bytes(new { externalId = external1, providerEventId = "provider-event-1",
            outcome = "Delivered", extra = "changed" }), DateTime.UtcNow);
    await ingress.AcceptAsync(changedPayload, token);
    await ConsumeAsync();
    await RequireAsync(changedPayload.ReceiptId, "Quarantined", 1, 1, 1);

    var semanticConflict = NewReceipt(external1, "provider-event-1", "Failed");
    await ingress.AcceptAsync(semanticConflict, token);
    await ConsumeAsync();
    await RequireAsync(semanticConflict.ReceiptId, "Quarantined", 1, 1, 1);
    var terminalConflict = NewReceipt(external1, "provider-event-2", "Failed");
    await ingress.AcceptAsync(terminalConflict, token);
    await ConsumeAsync();
    await RequireAsync(terminalConflict.ReceiptId, "Quarantined", 1, 1, 1);
    Console.WriteLine("DUPLICATE_AND_CONFLICT_NO_EXTRA_EFFECT");

    await results.ClaimAsync(attempts[1], 1, provider, owner, token);
    await results.RecordIntentAsync(attempts[1], 1, provider, owner, token);
    await results.RecordResultAsync(attempts[1].Id,
        new SubmitResult(Guid.NewGuid(), AttemptState.Accepted, external2, "second-accepted"u8.ToArray()), token);
    var postCommit = NewReceipt(external2, "provider-event-3", "Delivered");
    await ingress.AcceptAsync(postCommit, token);
    await using (var disconnected = await factory.CreateConnectionAsync(token))
    await using (var cut = await disconnected.CreateChannelAsync(cancellationToken: token))
    {
        var unacked = await cut.BasicGetAsync(queue, autoAck: false, token)
            ?? throw new InvalidOperationException("Post-commit DLR was absent.");
        if (unacked.BasicProperties.MessageId != postCommit.ReceiptId.ToString("N"))
            throw new InvalidOperationException("The wrong receipt was cut.");
        if (await processor.StoreAndApplyAsync(postCommit, token) != DlrProcessingState.Linked)
            throw new InvalidOperationException("Post-commit DLR did not link.");
        // Dispose the dedicated consumer connection without acknowledging the delivery.
    }
    await ConsumeAsync();
    await RequireAsync(postCommit.ReceiptId, "Linked", 2, 2, 2);
    Console.WriteLine("SQL_COMMIT_BEFORE_BROKER_ACK_REPLAY_NO_DUPLICATE_EFFECT");
    await results.ClaimAsync(attempts[2], 1, provider, owner, token);
    await new SubmitResultProcessor(results, new SimulatedSubmitter(external1)).SubmitAsync(attempts[2], 1, provider, owner, token);
    var ambiguous = NewReceipt(external1, "reused-external", "Delivered");
    await ingress.AcceptAsync(ambiguous, token);
    await ConsumeAsync();
    await RequireAsync(ambiguous.ReceiptId, "Quarantined", 2, 2, 2);

    await VerifyHostedWorkerAsync(connectionString, user, password, rabbitPort, broker, provider, attempts[3], owner, token);
    Console.WriteLine("DLR_HOST_EXPLICITLY_ENABLED_AND_PROCESSED_CONFIRMED_QUEUE_MESSAGE");

    await using var empty = await broker.CreateChannelAsync(cancellationToken: token);
    if (await empty.BasicGetAsync(queue, autoAck: false, token) is not null)
        throw new InvalidOperationException("A confirmed DLR remains unprocessed.");
}
finally
{
    await setup.QueueDeleteAsync(queue, cancellationToken: CancellationToken.None);
    await using var cleanup = new SqlCommand("""
        DELETE integration.DlrQuarantine WHERE ReceiptId IN
            (SELECT ReceiptId FROM integration.InboundReceipts WHERE ProviderAccount = @provider);
        DELETE f FROM customer.DlrFinancialReviewIntents f JOIN messaging.Parts p ON p.Id = f.PartId WHERE p.MessageId = @message;
        DELETE d FROM integration.PartDeliveryStates d JOIN messaging.Parts p ON p.Id = d.PartId WHERE p.MessageId = @message;
        DELETE integration.DlrSemanticEvents WHERE ProviderAccount = @provider;
        DELETE integration.InboundReceipts WHERE ProviderAccount = @provider;
        DELETE integration.ProviderAttemptCorrelations WHERE ProviderAccount = @provider;
        DELETE messaging.SubmitResults WHERE AttemptId IN (SELECT AttemptId FROM messaging.SendAttempts WHERE ProviderAccount = @provider);
        DELETE messaging.SendAttempts WHERE ProviderAccount = @provider;
        DELETE c FROM messaging.DispatchClaims c JOIN messaging.Parts p ON p.Id = c.PartId WHERE p.MessageId = @message;
        DELETE messaging.DispatchOwners WHERE CustomerId = @customer;
        DELETE integration.PublicationConfirmations WHERE EventId = @event;
        DELETE integration.OutboxEvents WHERE EventId = @event;
        IF NOT EXISTS (SELECT 1 FROM messaging.AdmissionReservations WHERE SubmissionId = @submission)
        BEGIN
            DELETE messaging.Parts WHERE MessageId = @message;
            DELETE messaging.Messages WHERE Id = @message;
            DELETE messaging.Submissions WHERE Id = @submission;
            DELETE customer.Customers WHERE Id = @customer;
            DELETE customer.Tenants WHERE Id = @tenant;
        END;
        """, sql);
    cleanup.Parameters.Add("@provider", SqlDbType.VarChar, 128).Value = provider;
    cleanup.Parameters.Add("@event", SqlDbType.UniqueIdentifier).Value = admissionEvent;
    cleanup.Parameters.Add("@message", SqlDbType.BigInt).Value = messageId;
    cleanup.Parameters.Add("@submission", SqlDbType.BigInt).Value = submissionId;
    cleanup.Parameters.Add("@customer", SqlDbType.BigInt).Value = customerId;
    cleanup.Parameters.Add("@tenant", SqlDbType.BigInt).Value = tenantId;
    await cleanup.ExecuteNonQueryAsync();
}

async Task RequireAsync(Guid receiptId, string state, int events, int projections, int intents)
{
    await using var query = new SqlCommand("""
        SELECT (SELECT ProcessingState FROM integration.InboundReceipts WHERE ReceiptId = @id),
               (SELECT COUNT(*) FROM integration.DlrSemanticEvents WHERE ProviderAccount = @provider),
               (SELECT COUNT(*) FROM integration.PartDeliveryStates WHERE PartId IN (@part1, @part2)),
               (SELECT COUNT(*) FROM customer.DlrFinancialReviewIntents
                   WHERE PartId IN (@part1, @part2) AND PolicyState = 'PendingPolicyReview'),
               (SELECT COUNT(*) FROM integration.DlrQuarantine WHERE ReceiptId = @id),
               (SELECT COUNT(*) FROM customer.AdmissionHoldLedger WHERE SubmissionId = @submission);
        """, sql);
    query.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = receiptId;
    query.Parameters.Add("@provider", SqlDbType.VarChar, 128).Value = provider;
    query.Parameters.Add("@part1", SqlDbType.BigInt).Value = partIds[0];
    query.Parameters.Add("@part2", SqlDbType.BigInt).Value = partIds[1];
    query.Parameters.Add("@submission", SqlDbType.BigInt).Value = submissionId;
    await using var row = await query.ExecuteReaderAsync(token);
    if (!await row.ReadAsync(token) || row.GetString(0) != state || row.GetInt32(1) != events
        || row.GetInt32(2) != projections || row.GetInt32(3) != intents
        || row.GetInt32(4) != (state == "Quarantined" ? 1 : 0) || row.GetInt32(5) != 2)
        throw new InvalidOperationException("TX08 SQL effect counts or state changed unexpectedly.");
}

static async Task VerifyHostedWorkerAsync(string connectionString, string user, string password, int rabbitPort,
    IConnection broker, string provider, SendAttempt attempt, Guid owner, CancellationToken token)
{
    var queue = "smsgateway-dlr-hosted-test-" + Guid.NewGuid().ToString("N");
    var receipt = new DlrReceipt(Guid.NewGuid(), provider, """{"externalId":"host-external","providerEventId":"host-event","outcome":"Delivered"}"""u8.ToArray(), DateTime.UtcNow);
    var builder = WebApplication.CreateBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
    builder.WebHost.UseUrls("http://127.0.0.1:0");
    var secret = Convert.ToHexString(RandomNumberGenerator.GetBytes(32));
    var disabledConfig = new ConfigurationBuilder().AddInMemoryCollection(
        new Dictionary<string, string?> { ["DlrProcessing:Enabled"] = "false" }).Build();
    var disabledServices = new ServiceCollection();
    disabledServices.AddDlrProcessing(disabledConfig);
    if (disabledServices.Any(d => d.ServiceType == typeof(IHostedService)
        && d.ImplementationType?.Name == "DlrProcessingWorker"))
        throw new InvalidOperationException("The DLR worker must be off unless explicitly enabled.");
    builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
    {
        ["ConnectionStrings:SmsGateway"] = connectionString,
        ["DlrProcessing:Enabled"] = "true",
        ["DlrProcessing:Host"] = "127.0.0.1",
        ["DlrProcessing:Port"] = rabbitPort.ToString(),
        ["DlrProcessing:VirtualHost"] = "/",
        ["DlrProcessing:User"] = user,
        ["DlrProcessing:Password"] = password,
        ["DlrProcessing:Queue"] = queue,
        ["DlrProcessing:Simulator:Enabled"] = "true",
        ["DlrProcessing:Simulator:ProviderAccount"] = receipt.ProviderAccount,
        ["DlrProcessing:Simulator:TokenSha256"] = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(secret)))
    });
    builder.Services.AddDlrProcessing(builder.Configuration);
    var available = builder.Services.Single(d => d.ServiceType == typeof(DlrProcessingOptions)).ImplementationInstance
        as DlrProcessingOptions ?? throw new InvalidOperationException("DLR options were not registered.");
    var host = builder.Build();
    host.MapDlrSimulator();
    try
    {
        await host.StartAsync(token);
        var ready = false;
        var readinessTimer = System.Diagnostics.Stopwatch.StartNew();
        while (!ready && readinessTimer.Elapsed < TimeSpan.FromSeconds(10))
        {
            try
            {
                await using var probe = await broker.CreateChannelAsync(cancellationToken: token);
                await probe.QueueDeclarePassiveAsync(queue, cancellationToken: token);
                ready = true;
            }
            catch (OperationInterruptedException) { await Task.Delay(100, token); }
        }
        if (!ready) throw new TimeoutException("The explicitly enabled DLR worker did not declare its queue.");
        using var client = new HttpClient { BaseAddress = new Uri(host.Urls.Single()) };
        var request = new DlrSimulatorEndpoint.SimulatorReceipt(receipt.ReceiptId, receipt.RawPayload, receipt.ReceivedAt);
        client.DefaultRequestHeaders.Authorization = new("Bearer", new string('0', 64));
        using var denied = await client.PostAsJsonAsync("/internal/simulator/dlr", request, token);
        if (denied.StatusCode != HttpStatusCode.Unauthorized)
            throw new InvalidOperationException("Unknown provider identity was accepted.");
        await using (var probe = await broker.CreateChannelAsync(cancellationToken: token))
            if ((await probe.QueueDeclarePassiveAsync(queue, cancellationToken: token)).MessageCount != 0)
                throw new InvalidOperationException("Denied DLR reached the queue.");
        client.DefaultRequestHeaders.Authorization = new("Bearer", secret);
        using var ack = await client.PostAsJsonAsync("/internal/simulator/dlr", request, token);
        if (ack.StatusCode != HttpStatusCode.NoContent)
            throw new InvalidOperationException("Authenticated DLR was not acknowledged.");
        await WaitForStateAsync("PendingCorrelation");
        var store = new SqlSubmitResultStore(connectionString);
        var submitter = new SubmitResultProcessor(store, new SimulatedSubmitter("host-external"));
        await store.ClaimAsync(attempt, 1, provider, owner, token);
        await submitter.SubmitAsync(attempt, 1, provider, owner, token);
        await WaitForStateAsync("Linked");

        var missingBuilder = WebApplication.CreateBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        missingBuilder.WebHost.UseUrls("http://127.0.0.1:0");
        missingBuilder.Configuration.AddConfiguration(builder.Configuration);
        missingBuilder.Services.AddSingleton(available with { Queue = queue + "-missing" });
        await using var missing = missingBuilder.Build();
        missing.MapDlrSimulator();
        await missing.StartAsync(token);
        using var missingClient = new HttpClient { BaseAddress = new Uri(missing.Urls.Single()) };
        missingClient.DefaultRequestHeaders.Authorization = new("Bearer", secret);
        using var unavailable = await missingClient.PostAsJsonAsync("/internal/simulator/dlr", request, token);
        if (unavailable.StatusCode != HttpStatusCode.ServiceUnavailable)
            throw new InvalidOperationException("The simulator acknowledged a DLR without a broker route.");
        await missing.StopAsync(token);
    }
    finally
    {
        await host.StopAsync(CancellationToken.None);
        await host.DisposeAsync();
        await using var cleanup = await broker.CreateChannelAsync(cancellationToken: CancellationToken.None);
        await cleanup.QueueDeleteAsync(queue, cancellationToken: CancellationToken.None);
    }

    async Task WaitForStateAsync(string expected)
    {
        var timer = System.Diagnostics.Stopwatch.StartNew();
        while (timer.Elapsed < TimeSpan.FromSeconds(15))
        {
            await using var sql = new SqlConnection(connectionString);
            await sql.OpenAsync(token);
            await using var query = new SqlCommand("SELECT ProcessingState FROM integration.InboundReceipts WHERE ReceiptId = @id AND ProviderAccount = @account;", sql);
            query.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = receipt.ReceiptId;
            query.Parameters.Add("@account", SqlDbType.VarChar, 128).Value = receipt.ProviderAccount;
            var state = (string?)await query.ExecuteScalarAsync(token);
            if (state == expected) return;
            await Task.Delay(100, token);
        }
        throw new TimeoutException($"The hosted DLR worker did not reach {expected}.");
    }
}

sealed class SimulatedSubmitter(string externalId) : ISmsSubmitter
{
    public int Calls { get; private set; }

    public Task<ProviderSubmitResponse> SubmitAsync(SendAttempt attempt, CancellationToken token)
    {
        Calls++;
        return Task.FromResult(new ProviderSubmitResponse(AttemptState.Accepted, externalId,
            JsonSerializer.SerializeToUtf8Bytes(new { providerMessageId = externalId })));
    }
}
