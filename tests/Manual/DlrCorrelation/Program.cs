using System.Data;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using RabbitMQ.Client;
using SmsGateway.Infrastructure;

var connectionString = Environment.GetEnvironmentVariable("TX02_SQL_CONNECTION")
    ?? throw new InvalidOperationException("TX02_SQL_CONNECTION is required.");
if (!new SqlConnectionStringBuilder(connectionString).InitialCatalog.Equals("SmsGatewayDB", StringComparison.OrdinalIgnoreCase))
    throw new InvalidOperationException("Only the development SmsGatewayDB is allowed.");
var user = Environment.GetEnvironmentVariable("TX02_RABBIT_USER")
    ?? throw new InvalidOperationException("TX02_RABBIT_USER is required.");
var password = Environment.GetEnvironmentVariable("TX02_RABBIT_PASSWORD")
    ?? throw new InvalidOperationException("TX02_RABBIT_PASSWORD is required.");
using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(90));
var token = limit.Token;
var run = Guid.NewGuid();
var queue = "smsgateway-dlr-correlation-" + run.ToString("N");
var provider = "simulator-" + run.ToString("N");
var external1 = "ext-1-" + run.ToString("N");
var external2 = "ext-2-" + run.ToString("N");
var attempts = new[] { Guid.NewGuid(), Guid.NewGuid() };
var partIds = new long[2];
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
        VALUES (@message, 1, 0, 0x41), (@message, 2, 0, 0x42);
    SELECT @tenant, @customer, @submission, @message,
        (SELECT Id FROM messaging.Parts WHERE MessageId = @message AND Ordinal = 1),
        (SELECT Id FROM messaging.Parts WHERE MessageId = @message AND Ordinal = 2);
    """, sql))
{
    fixture.Parameters.Add("@code", SqlDbType.VarChar, 64).Value = provider;
    await using var row = await fixture.ExecuteReaderAsync(token);
    if (!await row.ReadAsync(token)) throw new InvalidOperationException("The DLR fixture was not created.");
    tenantId = row.GetInt64(0); customerId = row.GetInt64(1);
    submissionId = row.GetInt64(2); messageId = row.GetInt64(3);
    partIds[0] = row.GetInt64(4); partIds[1] = row.GetInt64(5);
}
var factory = new ConnectionFactory { HostName = "127.0.0.1", UserName = user, Password = password };
await using var broker = await factory.CreateConnectionAsync(token);
await using var setup = await broker.CreateChannelAsync(cancellationToken: token);
await setup.QueueDeclareAsync(queue, durable: true, exclusive: false, autoDelete: false,
    arguments: new Dictionary<string, object?> { ["x-queue-type"] = "quorum" }, cancellationToken: token);
var processor = new SqlDlrProcessor(connectionString);
var correlations = new SqlProviderCorrelationStore(connectionString);
try
{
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

    var firstEvidence = Guid.NewGuid();
    var firstAcceptedAt = DateTime.UtcNow;
    await correlations.RegisterAcceptedAsync(attempts[0], partIds[0], provider, external1,
        firstEvidence, firstAcceptedAt, token);
    await correlations.RegisterAcceptedAsync(attempts[0], partIds[0], provider, external1,
        firstEvidence, firstAcceptedAt, token);
    try
    {
        await correlations.RegisterAcceptedAsync(Guid.NewGuid(), partIds[1], provider, external1,
            Guid.NewGuid(), DateTime.UtcNow, token);
        throw new InvalidOperationException("External provider identity was reused.");
    }
    catch (SqlException error) when (error.Number is 2601 or 2627) { }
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

    await correlations.RegisterAcceptedAsync(attempts[1], partIds[1], provider, external2,
        Guid.NewGuid(), DateTime.UtcNow, token);
    var postCommit = NewReceipt(external2, "provider-event-3", "Delivered");
    await ingress.AcceptAsync(postCommit, token);
    await using (var cut = await broker.CreateChannelAsync(cancellationToken: token))
    {
        var unacked = await cut.BasicGetAsync(queue, autoAck: false, token)
            ?? throw new InvalidOperationException("Post-commit DLR was absent.");
        if (unacked.BasicProperties.MessageId != postCommit.ReceiptId.ToString("N"))
            throw new InvalidOperationException("The wrong receipt was cut.");
        if (await processor.StoreAndApplyAsync(postCommit, token) != DlrProcessingState.Linked)
            throw new InvalidOperationException("Post-commit DLR did not link.");
        // Closing the dedicated channel represents a consumer crash before broker ACK.
    }
    await ConsumeAsync();
    await RequireAsync(postCommit.ReceiptId, "Linked", 2, 2, 2);
    Console.WriteLine("SQL_COMMIT_BEFORE_BROKER_ACK_REPLAY_NO_DUPLICATE_EFFECT");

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
        DELETE customer.DlrFinancialReviewIntents WHERE PartId IN (@part1, @part2);
        DELETE integration.PartDeliveryStates WHERE PartId IN (@part1, @part2);
        DELETE integration.DlrSemanticEvents WHERE ProviderAccount = @provider;
        DELETE integration.InboundReceipts WHERE ProviderAccount = @provider;
        DELETE integration.ProviderAttemptCorrelations WHERE ProviderAccount = @provider;
        DELETE messaging.Parts WHERE MessageId = @message;
        DELETE messaging.Messages WHERE Id = @message;
        DELETE messaging.Submissions WHERE Id = @submission;
        DELETE customer.Customers WHERE Id = @customer;
        DELETE customer.Tenants WHERE Id = @tenant;
        """, sql);
    cleanup.Parameters.Add("@provider", SqlDbType.VarChar, 128).Value = provider;
    cleanup.Parameters.Add("@part1", SqlDbType.BigInt).Value = partIds[0];
    cleanup.Parameters.Add("@part2", SqlDbType.BigInt).Value = partIds[1];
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
               (SELECT COUNT(*) FROM integration.DlrQuarantine WHERE ReceiptId = @id);
        """, sql);
    query.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = receiptId;
    query.Parameters.Add("@provider", SqlDbType.VarChar, 128).Value = provider;
    query.Parameters.Add("@part1", SqlDbType.BigInt).Value = partIds[0];
    query.Parameters.Add("@part2", SqlDbType.BigInt).Value = partIds[1];
    await using var row = await query.ExecuteReaderAsync(token);
    if (!await row.ReadAsync(token) || row.GetString(0) != state || row.GetInt32(1) != events
        || row.GetInt32(2) != projections || row.GetInt32(3) != intents
        || row.GetInt32(4) != (state == "Quarantined" ? 1 : 0))
        throw new InvalidOperationException("TX08 SQL effect counts or state changed unexpectedly.");
}
