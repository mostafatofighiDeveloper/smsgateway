using System.Data;
using Microsoft.Data.SqlClient;
using SmsGateway.Infrastructure;

var connectionString = Environment.GetEnvironmentVariable("TX02_SQL_CONNECTION")
    ?? throw new Exception("TX02_SQL_CONNECTION is required.");
var streamName = Environment.GetEnvironmentVariable("TX02_STREAM")
    ?? throw new Exception("TX02_STREAM is required.");
var producerName = "allocation-race-" + Guid.NewGuid().ToString("N");
var first = Guid.NewGuid();
var second = Guid.NewGuid();
await using var db = new SqlConnection(connectionString);
await db.OpenAsync();
await using (var setup = new SqlCommand("""
    INSERT integration.StreamProducers(ProducerName, StreamName, NextPublishingId)
    VALUES (@producer, @stream, 1);
    INSERT integration.OutboxEvents(EventId, SubmissionId, EventType, SchemaVersion, Payload, CreatedAt, PublishedAt)
    SELECT @first, SubmissionId, EventType, SchemaVersion, Payload, SYSUTCDATETIME(), NULL
    FROM (SELECT TOP(1) * FROM integration.OutboxEvents WHERE EventType = 'AdmissionRecorded') source;
    INSERT integration.OutboxEvents(EventId, SubmissionId, EventType, SchemaVersion, Payload, CreatedAt, PublishedAt)
    SELECT @second, SubmissionId, EventType, SchemaVersion, Payload, SYSUTCDATETIME(), NULL
    FROM (SELECT TOP(1) * FROM integration.OutboxEvents WHERE EventType = 'AdmissionRecorded') source;
    """, db))
{
    setup.Parameters.Add("@producer", SqlDbType.NVarChar, 128).Value = producerName;
    setup.Parameters.Add("@stream", SqlDbType.NVarChar, 128).Value = streamName;
    setup.Parameters.Add("@first", SqlDbType.UniqueIdentifier).Value = first;
    setup.Parameters.Add("@second", SqlDbType.UniqueIdentifier).Value = second;
    await setup.ExecuteNonQueryAsync();
}
try
{
    var ids = new SqlPublishingIdStore(connectionString);
    async Task<long> AllocateOrBlocked(Guid eventId)
    {
        try { return await ids.GetOrAllocateAsync(eventId, producerName, streamName, default); }
        catch (SqlException error) when (error.Number == 51045) { return -1; }
    }
    var results = await Task.WhenAll(AllocateOrBlocked(first), AllocateOrBlocked(second));
    Console.WriteLine($"RESULTS {results[0]}/{results[1]}");
    if (results.Count(id => id == 1) != 1 || results.Count(id => id == -1) != 1)
        throw new Exception("Concurrent allocation did not fail closed.");
    await using (var owner = await ids.AcquireProducerAsync(producerName, default))
    {
        try
        {
            await using var duplicate = await ids.AcquireProducerAsync(producerName, default);
            throw new Exception("A second producer acquired the same session lock.");
        }
        catch (InvalidOperationException error) when (error.Message == "Producer is already owned by another session.")
        {
            Console.WriteLine("SECOND_OWNER_BLOCKED");
        }
    }
    await using (var newOwner = await ids.AcquireProducerAsync(producerName, default))
        Console.WriteLine("OWNER_REACQUIRED");
}
finally
{
    await using var cleanup = new SqlCommand("""
        DELETE integration.StreamPublishingIds WHERE EventId IN (@first, @second);
        DELETE integration.OutboxEvents WHERE EventId IN (@first, @second);
        DELETE integration.StreamProducers WHERE ProducerName = @producer;
        """, db);
    cleanup.Parameters.Add("@first", SqlDbType.UniqueIdentifier).Value = first;
    cleanup.Parameters.Add("@second", SqlDbType.UniqueIdentifier).Value = second;
    cleanup.Parameters.Add("@producer", SqlDbType.NVarChar, 128).Value = producerName;
    await cleanup.ExecuteNonQueryAsync();
}
