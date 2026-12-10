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
            var target = NewEvent("wanted");
            var incarnation = Guid.NewGuid();
            var reader = new StreamEventPositionReader(system);
            try
            {
                var before = NewEvent("before");
                var after = NewEvent("after");
                await PublishAsync(system, stream, "setup", 1, Marker(incarnation), timeout);
                await PublishAsync(system, stream, "first", 1, before, timeout);
                await PublishAsync(system, stream, "second", 1, target, timeout);
                await PublishAsync(system, stream, "first", 2, after, timeout);
                await PublishAsync(system, stream, "second", 1, target, timeout);

                var location = await reader.ResolveAsync(stream, incarnation, target, 3, default);
                var afterLocation = await reader.ResolveAsync(stream, incarnation, after, 3, default);
                if (location != new JournalPosition(incarnation, stream, 2) || afterLocation.Offset != 3)
                    throw new InvalidOperationException("The shared stream returned the wrong event offset.");
                await RequireRejectedAsync(reader.ResolveAsync(stream, incarnation, NewEvent("missing"), 3, default), "absent");
                var conflict = target with { Envelope = target.Envelope.Replace("wanted", "wrong") };
                await RequireRejectedAsync(reader.ResolveAsync(stream, incarnation, conflict, 3, default), "conflicting");
                await PublishAsync(system, stream, "second", 2, target, timeout);
                await RequireRejectedAsync(reader.ResolveAsync(stream, incarnation, target, 4, default), "more than once");
                Console.WriteLine($"SHARED_STREAM_OFFSET_VERIFIED OFFSET={location.Offset} ABSENCE_CONFLICT_DUPLICATE_REJECTED");
            }
            finally { await system.DeleteStream(stream); }

            var replacementIncarnation = Guid.NewGuid();
            await system.CreateStream(new StreamSpec(stream));
            try
            {
                await PublishAsync(system, stream, "setup", 1, Marker(replacementIncarnation), timeout);
                await PublishAsync(system, stream, "first", 1, NewEvent("before"), timeout);
                await PublishAsync(system, stream, "second", 1, target, timeout);
                await RequireRejectedAsync(reader.ResolveAsync(stream, incarnation, target, 2, default), "incarnation");
                var actual = await reader.ResolveAsync(stream, replacementIncarnation, target, 2, default);
                if (actual != new JournalPosition(replacementIncarnation, stream, 2))
                    throw new InvalidOperationException("The replacement stream identity did not verify.");
                Console.WriteLine("SAME_NAME_RECREATION_REJECTED_OLD_INCARNATION");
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

    private static PublicationEvent Marker(Guid incarnation) => new(Guid.Empty, "StreamMarker", 1,
        Encoding.UTF8.GetString(StreamEventPositionReader.EncodeIncarnationMarker(incarnation)));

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

    private static async Task RequireRejectedAsync(Task<JournalPosition> operation, string reason)
    {
        try { await operation; }
        catch (InvalidDataException error) when (error.Message.Contains(reason, StringComparison.Ordinal)) { return; }
        throw new InvalidOperationException($"Expected journal lookup rejection for: {reason}.");
    }
}
