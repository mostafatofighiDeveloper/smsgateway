using System.Buffers;
using System.Text;
using System.Text.Json;
using RabbitMQ.Stream.Client;
using SmsGateway.Application;

namespace SmsGateway.Infrastructure;

public sealed class StreamEventPositionReader(StreamSystem system)
{
    public async Task<long> ResolveAsync(string stream, PublicationEvent publication, long firstOffset,
        long lastOffset, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stream);
        ArgumentOutOfRangeException.ThrowIfEqual(publication.EventId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfNegative(firstOffset);
        ArgumentOutOfRangeException.ThrowIfLessThan(lastOffset, firstOffset);
        if (lastOffset - firstOffset >= 10_000)
            throw new ArgumentOutOfRangeException(nameof(lastOffset), "The lookup window is limited to 10,000 offsets.");

        var target = Encoding.UTF8.GetBytes(publication.Envelope);
        var result = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        var next = (ulong)firstOffset;
        long? match = null;
        cancellationToken.ThrowIfCancellationRequested();
        var consumer = await system.CreateRawConsumer(new RawConsumerConfig(stream)
        {
            OffsetSpec = new OffsetTypeOffset((ulong)firstOffset),
            MessageHandler = (_, context, message) =>
            {
                if (result.Task.IsCompleted || context.Offset < (ulong)firstOffset)
                    return Task.CompletedTask;

                try
                {
                    if (context.Offset != next)
                        throw new InvalidDataException("A journal offset in the requested window is missing.");

                    var bytes = message.Data.Contents;
                    using var envelope = JsonDocument.Parse(bytes);
                    if (!envelope.RootElement.TryGetProperty("eventId", out var id)
                        || id.ValueKind != JsonValueKind.String || !id.TryGetGuid(out var eventId))
                        throw new InvalidDataException("A journal event has no valid event ID.");

                    if (eventId == publication.EventId)
                    {
                        if (!bytes.ToArray().AsSpan().SequenceEqual(target))
                            throw new InvalidDataException("The journal contains conflicting content for this event.");
                        if (match is not null)
                            throw new InvalidDataException("The journal contains this event more than once in the window.");
                        match = checked((long)context.Offset);
                    }

                    if (context.Offset == (ulong)lastOffset)
                    {
                        if (match is long offset)
                            result.TrySetResult(offset);
                        else
                            result.TrySetException(new InvalidDataException("The event is absent from the requested window."));
                    }
                    next++;
                }
                catch (Exception error) when (error is JsonException or InvalidDataException or InvalidOperationException)
                {
                    result.TrySetException(error);
                }
                return Task.CompletedTask;
            },
            ConnectionClosedHandler = _ =>
            {
                result.TrySetException(new IOException("The journal consumer disconnected during lookup."));
                return Task.CompletedTask;
            }
        });

        try { return await result.Task.WaitAsync(TimeSpan.FromSeconds(15), cancellationToken); }
        finally { await consumer.Close(); }
    }
}
