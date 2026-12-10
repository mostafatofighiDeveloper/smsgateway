using System.Buffers;
using System.Text;
using RabbitMQ.Stream.Client;

internal static class StreamReplayCheck
{
    public static async Task RequireSingleCopyAsync(StreamSystem system, string stream, string payload,
        string marker, TimeSpan timeout)
    {
        var seen = new List<string>();
        var contents = new TaskCompletionSource<string[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        var consumer = await system.CreateRawConsumer(new RawConsumerConfig(stream)
        {
            OffsetSpec = new OffsetTypeFirst(),
            MessageHandler = (_, _, message) =>
            {
                var body = Encoding.UTF8.GetString(message.Data.Contents.ToArray());
                seen.Add(body);
                if (body == marker)
                    contents.TrySetResult(seen.ToArray());
                return Task.CompletedTask;
            }
        });
        try
        {
            var messages = await contents.Task.WaitAsync(timeout);
            if (!messages.SequenceEqual([payload, marker]))
                throw new InvalidOperationException("Replay did not leave exactly one copy before the marker.");
        }
        finally { await consumer.Close(); }
    }
}
