using System.Data;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;
using SmsGateway.Infrastructure;

var stream = Environment.GetEnvironmentVariable("TX02_STREAM") ?? throw new Exception("TX02_STREAM is required.");
var cs = Environment.GetEnvironmentVariable("TX02_SQL_CONNECTION") ?? throw new Exception("TX02_SQL_CONNECTION is required.");
var user = Environment.GetEnvironmentVariable("TX02_RABBIT_USER") ?? throw new Exception("TX02_RABBIT_USER is required.");
var password = Environment.GetEnvironmentVariable("TX02_RABBIT_PASSWORD") ?? throw new Exception("TX02_RABBIT_PASSWORD is required.");
var managementUrl = Environment.GetEnvironmentVariable("TX02_MANAGEMENT_URL") ?? throw new Exception("TX02_MANAGEMENT_URL is required.");
var eventId = Guid.NewGuid();
var producerName = "fault-" + eventId.ToString("N");
await using var db = new SqlConnection(cs);
await db.OpenAsync();
await using (var setup = new SqlCommand("""
    INSERT integration.OutboxEvents(EventId, SubmissionId, EventType, SchemaVersion, Payload, CreatedAt, PublishedAt)
    SELECT TOP(1) @id, SubmissionId, EventType, SchemaVersion, Payload, SYSUTCDATETIME(), NULL
    FROM integration.OutboxEvents WHERE EventType = 'AdmissionRecorded';
    INSERT integration.StreamProducers(ProducerName, StreamName, NextPublishingId)
    VALUES (@producer, @stream, 1);
    """, db))
{
    setup.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = eventId;
    setup.Parameters.Add("@producer", SqlDbType.NVarChar, 128).Value = producerName;
    setup.Parameters.Add("@stream", SqlDbType.NVarChar, 128).Value = stream;
    await setup.ExecuteNonQueryAsync();
}
var ids = new SqlPublishingIdStore(cs);
var publishingId = await ids.GetOrAllocateAsync(eventId, producerName, stream, default);
try
{
    await ids.GetOrAllocateAsync(eventId, producerName, stream + "-wrong", default);
    throw new Exception("Producer-to-stream mismatch was accepted.");
}
catch (SqlException error) when (error.Number == 51044)
{
    Console.WriteLine("MISMATCH_REJECTED");
}
var nextEventId = Guid.NewGuid();
await using (var setupNext = new SqlCommand("""
    INSERT integration.OutboxEvents(EventId, SubmissionId, EventType, SchemaVersion, Payload, CreatedAt, PublishedAt)
    SELECT @next, SubmissionId, EventType, SchemaVersion, Payload, SYSUTCDATETIME(), NULL
    FROM integration.OutboxEvents WHERE EventId = @first;
    """, db))
{
    setupNext.Parameters.Add("@next", SqlDbType.UniqueIdentifier).Value = nextEventId;
    setupNext.Parameters.Add("@first", SqlDbType.UniqueIdentifier).Value = eventId;
    await setupNext.ExecuteNonQueryAsync();
}
try
{
    try
    {
        await ids.GetOrAllocateAsync(nextEventId, producerName, stream, default);
        throw new Exception("A later event was allocated before the first Outbox confirmation.");
    }
    catch (SqlException error) when (error.Number == 51045)
    {
        Console.WriteLine("NEXT_EVENT_BLOCKED");
    }
}
finally
{
    await using var cleanup = new SqlCommand("DELETE integration.OutboxEvents WHERE EventId = @next", db);
    cleanup.Parameters.Add("@next", SqlDbType.UniqueIdentifier).Value = nextEventId;
    await cleanup.ExecuteNonQueryAsync();
}
using var http = new HttpClient();
http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic", Convert.ToBase64String(Encoding.ASCII.GetBytes(user + ":" + password)));
async Task<int> CountAsync()
{
    using var body = JsonDocument.Parse(await http.GetStringAsync(managementUrl.TrimEnd('/') + "/api/queues/%2F/" + stream));
    return body.RootElement.GetProperty("messages").GetInt32();
}
var before = await CountAsync();
var system = await StreamSystem.Create(new StreamSystemConfig { UserName = user, Password = password });
try
{
    // Simulate the application losing the confirmation callback after broker append.
    var producer = await DeduplicatingProducer.Create(new DeduplicatingProducerConfig(system, stream, producerName)
    {
        ConfirmationHandler = _ => Task.CompletedTask
    });
    try
    {
        await producer.Send((ulong)publishingId, new Message(Encoding.UTF8.GetBytes("fault-probe")));
        var deadline = DateTime.UtcNow.AddSeconds(15);
        while (await CountAsync() == before && DateTime.UtcNow < deadline) await Task.Delay(100);
        if (await CountAsync() != before + 1) throw new Exception("Broker append was not observed.");
    }
    finally { await producer.Close(); }
}
finally { await system.Close(); }
var afterLostAck = await CountAsync();
var replayId = await new StreamPublicationProbe(ids).SendConfirmedAsync(eventId, producerName, stream, "fault-probe", default);
var afterReplay = await CountAsync();
await using var check = new SqlCommand("SELECT COUNT(*) FROM integration.OutboxEvents WHERE EventId=@id AND PublishedAt IS NULL", db);
check.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = eventId;
var pending = (int)(await check.ExecuteScalarAsync())!;
Console.WriteLine($"EVENT {eventId} ID {publishingId} REPLAY {replayId} COUNTS {before}/{afterLostAck}/{afterReplay} PENDING {pending}");
if (replayId != publishingId || afterReplay != afterLostAck || pending != 1)
    throw new Exception("Fault recovery invariant failed.");
