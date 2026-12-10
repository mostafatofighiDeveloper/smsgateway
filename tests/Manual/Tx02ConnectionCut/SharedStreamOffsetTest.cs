using System.Text;
using System.Text.Json;
using RabbitMQ.Stream.Client;
using SmsGateway.Application;
using SmsGateway.Infrastructure;

internal static class SharedStreamOffsetTest
{
    public static async Task RunAsync(StreamSystemConfig config, string stream, TimeSpan timeout)
    {
        var system = await StreamSystem.Create(config);
        try
        {
            await system.CreateStream(new StreamSpec(stream));
            try
            {
                var target = NewEvent("wanted");
                var before = NewEvent("before");
                var after = NewEvent("after");
                await PublishAsync(system, stream, "first", 1, before, timeout);
                await PublishAsync(system, stream, "second", 1, target, timeout);
                await PublishAsync(system, stream, "first", 2, after, timeout);
                await PublishAsync(system, stream, "second", 1, target, timeout);

                var reader = new StreamEventPositionReader(system);
                var offset = await reader.ResolveAsync(stream, target, 0, 2, default);
                if (offset != 1 || await reader.ResolveAsync(stream, after, 1, 2, default) != 2)
                    throw new InvalidOperationException("The shared stream returned the wrong event offset.");
                await RequireRejectedAsync(reader.ResolveAsync(stream, target, 2, 2, default), "absent");
                var conflict = target with { Envelope = target.Envelope.Replace("wanted", "wrong") };
                await RequireRejectedAsync(reader.ResolveAsync(stream, conflict, 0, 2, default), "conflicting");
                await PublishAsync(system, stream, "second", 2, target, timeout);
                await RequireRejectedAsync(reader.ResolveAsync(stream, target, 0, 3, default), "more than once");
                Console.WriteLine($"SHARED_STREAM_OFFSET_VERIFIED OFFSET={offset} ABSENCE_CONFLICT_DUPLICATE_REJECTED");
            }
            finally { await system.DeleteStream(stream); }
        }
        finally { await system.Close(); }
    }

    private static PublicationEvent NewEvent(string value)
    {
        var id = Guid.NewGuid();
        return new PublicationEvent(id, "AdmissionRecorded", 1, JsonSerializer.Serialize(new { eventId = id, value }));
    }

    private static async Task PublishAsync(StreamSystem system, string stream, string name, ulong id,
        PublicationEvent publication, TimeSpan timeout)
    {
        var receipt = new TaskCompletionSource<Confirmation>(TaskCreationOptions.RunContinuationsAsynchronously);
        var producer = await system.CreateRawProducer(new RawProducerConfig(stream)
        {
            Reference = name,
            ConfirmHandler = confirmation => receipt.TrySetResult(confirmation)
        });
        try
        {
            await producer.Send(id, new Message(Encoding.UTF8.GetBytes(publication.Envelope)));
            var result = await receipt.Task.WaitAsync(timeout);
            if (result.Code != ResponseCode.Ok || result.PublishingId != id)
                throw new InvalidOperationException("The test publication was not confirmed.");
        }
        finally { await producer.Close(); }
    }

    private static async Task RequireRejectedAsync(Task<long> operation, string reason)
    {
        try { await operation; }
        catch (InvalidDataException error) when (error.Message.Contains(reason, StringComparison.Ordinal)) { return; }
        throw new InvalidOperationException($"Expected journal lookup rejection for: {reason}.");
    }
}
