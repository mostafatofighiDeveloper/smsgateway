using System.Buffers;
using System.Text;
using RabbitMQ.Stream.Client;

internal static class StreamReplayCheck
{
    public static async Task<ulong> ReadOffsetAsync(StreamSystem system, string stream, string payload,
        TimeSpan timeout)
    {
        var observed = new TaskCompletionSource<ulong>(TaskCreationOptions.RunContinuationsAsynchronously);
        var consumer = await system.CreateRawConsumer(new RawConsumerConfig(stream)
        {
            OffsetSpec = new OffsetTypeFirst(),
            MessageHandler = (_, context, message) =>
            {
                if (Encoding.UTF8.GetString(message.Data.Contents.ToArray()) == payload)
                    observed.TrySetResult(context.Offset);
                return Task.CompletedTask;
            }
        });
        try { return await observed.Task.WaitAsync(timeout); }
        finally { await consumer.Close(); }
    }

    public static async Task<ulong> RequireSingleCopyAsync(StreamSystem system, string stream, string payload,
        string marker, TimeSpan timeout)
    {
        var seen = new List<(string Body, ulong Offset)>();
        var contents = new TaskCompletionSource<(string Body, ulong Offset)[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        var consumer = await system.CreateRawConsumer(new RawConsumerConfig(stream)
        {
            OffsetSpec = new OffsetTypeFirst(),
            MessageHandler = (_, context, message) =>
            {
                var body = Encoding.UTF8.GetString(message.Data.Contents.ToArray());
                seen.Add((body, context.Offset));
                if (body == marker)
                    contents.TrySetResult(seen.ToArray());
                return Task.CompletedTask;
            }
        });
        try
        {
            var messages = await contents.Task.WaitAsync(timeout);
            if (!messages.Select(message => message.Body).SequenceEqual([payload, marker]))
                throw new InvalidOperationException("Replay did not leave exactly one copy before the marker.");
            return messages[0].Offset;
        }
        finally { await consumer.Close(); }
    }
}
