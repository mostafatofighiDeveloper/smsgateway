using System.Data;
using Microsoft.Data.SqlClient;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using SmsGateway.Infrastructure;

var connectionString = Environment.GetEnvironmentVariable("TX02_SQL_CONNECTION")
    ?? throw new InvalidOperationException("TX02_SQL_CONNECTION is required.");
if (new SqlConnectionStringBuilder(connectionString).InitialCatalog != "SmsGatewayDB")
    throw new InvalidOperationException("Only the development SmsGatewayDB is allowed.");
var user = Environment.GetEnvironmentVariable("TX02_RABBIT_USER")
    ?? throw new InvalidOperationException("TX02_RABBIT_USER is required.");
var password = Environment.GetEnvironmentVariable("TX02_RABBIT_PASSWORD")
    ?? throw new InvalidOperationException("TX02_RABBIT_PASSWORD is required.");
var queue = "smsgateway-dlr-test-" + Guid.NewGuid().ToString("N");
var receipt = new DlrReceipt(Guid.NewGuid(), "development-simulator", "dlr:delivered:synthetic"u8.ToArray(), DateTime.UtcNow);
var outageReceipt = new DlrReceipt(Guid.NewGuid(), "development-simulator", "dlr:pending:synthetic"u8.ToArray(), DateTime.UtcNow);
var committedReceipt = new DlrReceipt(Guid.NewGuid(), "development-simulator", "dlr:committed:synthetic"u8.ToArray(), DateTime.UtcNow);
var rabbitPort = int.TryParse(Environment.GetEnvironmentVariable("TX02_RABBIT_PORT"), out var configuredPort)
    ? configuredPort : 5672;
var factory = new ConnectionFactory { HostName = "127.0.0.1", Port = rabbitPort, UserName = user, Password = password };
using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(45));
var token = limit.Token;
await using var broker = await factory.CreateConnectionAsync(token);
await using var setup = await broker.CreateChannelAsync(cancellationToken: token);
await setup.QueueDeclareAsync(queue, durable: true, exclusive: false, autoDelete: false,
    arguments: new Dictionary<string, object?> { ["x-queue-type"] = "quorum" }, cancellationToken: token);
var store = new SqlDlrReceiptStore(connectionString);
try
{
    await using (var missing = await QuorumDlrIngress.OpenAsync(broker, queue + "-missing", token))
    {
        try
        {
            await missing.AcceptAsync(receipt, token);
            throw new InvalidOperationException("Unroutable DLR was acknowledged.");
        }
        catch (PublishException) { }
    }
    Console.WriteLine("TX07_UNROUTABLE_WITHHELD_PROVIDER_ACK");
    await using var ingress = await QuorumDlrIngress.OpenAsync(broker, queue, token);
    await ingress.AcceptAsync(receipt, token);
    Console.WriteLine("TX07_BROKER_CONFIRMED_ACK_ELIGIBLE");

    // A consumer receives the message but exits without broker ACK.
    await using (var crashed = await broker.CreateChannelAsync(cancellationToken: token))
    {
        var unacked = await crashed.BasicGetAsync(queue, autoAck: false, token)
            ?? throw new InvalidOperationException("Confirmed DLR is absent.");
        if (unacked.BasicProperties.MessageId != receipt.ReceiptId.ToString("N"))
            throw new InvalidOperationException("Wrong receipt identity.");
    }
    await using (var recovered = await broker.CreateChannelAsync(cancellationToken: token))
    {
        var consumer = new QuorumDlrConsumer(recovered, queue, store);
        if (!await consumer.ProcessOneAsync(token)) throw new InvalidOperationException("Crash recovery failed.");
    }
    await RequireSqlAsync(connectionString, receipt, 1);

    await ingress.AcceptAsync(receipt, token);
    await using (var duplicate = await broker.CreateChannelAsync(cancellationToken: token))
    {
        if (!await new QuorumDlrConsumer(duplicate, queue, store).ProcessOneAsync(token))
            throw new InvalidOperationException("Duplicate DLR was not consumed.");
    }
    await RequireSqlAsync(connectionString, receipt, 1);
    try
    {
        await store.StoreAsync(receipt with { RawPayload = "conflicting"u8.ToArray() }, token);
        throw new InvalidOperationException("Conflicting receipt identity was accepted.");
    }
    catch (InvalidDataException) { }

    await ingress.AcceptAsync(outageReceipt, token);
    var unavailable = new SqlConnectionStringBuilder(connectionString)
    {
        DataSource = "127.0.0.1,1", ConnectTimeout = 1, ConnectRetryCount = 0
    };
    await using (var failed = await broker.CreateChannelAsync(cancellationToken: token))
    {
        try
        {
            await new QuorumDlrConsumer(failed, queue, new SqlDlrReceiptStore(unavailable.ConnectionString))
                .ProcessOneAsync(token);
            throw new InvalidOperationException("The SQL outage was not observed.");
        }
        catch (SqlException) { }
    }
    await using (var recovered = await broker.CreateChannelAsync(cancellationToken: token))
    {
        if (!await new QuorumDlrConsumer(recovered, queue, store).ProcessOneAsync(token))
            throw new InvalidOperationException("SQL recovery did not redeliver the DLR.");
    }
    await RequireSqlAsync(connectionString, outageReceipt, 1);
    await ingress.AcceptAsync(committedReceipt, token);
    await using (var afterCommit = await broker.CreateChannelAsync(cancellationToken: token))
    {
        var unacked = await afterCommit.BasicGetAsync(queue, autoAck: false, token)
            ?? throw new InvalidOperationException("The post-commit receipt was absent.");
        if (!await store.StoreAsync(committedReceipt, token))
            throw new InvalidOperationException("The post-commit receipt was already stored.");
        // Simulate process loss after SQL commit, before broker ACK.
    }
    await using (var recovered = await broker.CreateChannelAsync(cancellationToken: token))
    {
        if (!await new QuorumDlrConsumer(recovered, queue, store).ProcessOneAsync(token))
            throw new InvalidOperationException("Post-commit redelivery failed.");
        if (await recovered.BasicGetAsync(queue, autoAck: false, token) is not null)
            throw new InvalidOperationException("A processed DLR remains in the queue.");
    }
    await RequireSqlAsync(connectionString, committedReceipt, 1);
    Console.WriteLine("TX08_REDELIVERY_AND_DUPLICATE_ONE_SQL_RECEIPT_ACK_AFTER_COMMIT");
    Console.WriteLine("TX08_SQL_CONNECTION_FAILURE_WITHHELD_BROKER_ACK_THEN_RECOVERED");
    Console.WriteLine("TX08_SQL_COMMIT_BEFORE_BROKER_ACK_REPLAY_IDEMPOTENT");
}
finally
{
    await setup.QueueDeleteAsync(queue, cancellationToken: CancellationToken.None);
    await using var sql = new SqlConnection(connectionString);
    await sql.OpenAsync();
    await using var cleanup = new SqlCommand("DELETE integration.InboundReceipts WHERE ReceiptId IN (@first, @second, @third);", sql);
    cleanup.Parameters.Add("@first", SqlDbType.UniqueIdentifier).Value = receipt.ReceiptId;
    cleanup.Parameters.Add("@second", SqlDbType.UniqueIdentifier).Value = outageReceipt.ReceiptId;
    cleanup.Parameters.Add("@third", SqlDbType.UniqueIdentifier).Value = committedReceipt.ReceiptId;
    await cleanup.ExecuteNonQueryAsync();
}

static async Task RequireSqlAsync(string connectionString, DlrReceipt receipt, int expected)
{
    await using var sql = new SqlConnection(connectionString);
    await sql.OpenAsync();
    await using var query = new SqlCommand("""
        SELECT COUNT(*), MAX(ProcessingState), MAX(DATALENGTH(RawPayload))
        FROM integration.InboundReceipts WHERE ReceiptId = @id AND ProviderAccount = @provider;
        """, sql);
    query.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = receipt.ReceiptId;
    query.Parameters.Add("@provider", SqlDbType.VarChar, 128).Value = receipt.ProviderAccount;
    await using var row = await query.ExecuteReaderAsync();
    if (!await row.ReadAsync() || row.GetInt32(0) != expected
        || row.GetString(1) != "PendingCorrelation" || row.GetInt64(2) != receipt.RawPayload.Length)
        throw new InvalidOperationException("SQL receipt evidence is not unique and durable.");
}
