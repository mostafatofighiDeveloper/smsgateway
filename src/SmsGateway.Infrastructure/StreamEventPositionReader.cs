using System.Buffers;
using System.Text;
using System.Text.Json;
using RabbitMQ.Stream.Client;
using SmsGateway.Application;

namespace SmsGateway.Infrastructure;

public sealed class StreamEventPositionReader(StreamSystem system)
{
    public async Task<JournalPosition> ResolveAsync(string stream, Guid expectedIncarnation, PublicationEvent publication,
        long lastOffset, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stream);
        ArgumentOutOfRangeException.ThrowIfEqual(expectedIncarnation, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfEqual(publication.EventId, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfLessThan(lastOffset, 1);
        if (lastOffset >= 10_000)
            throw new ArgumentOutOfRangeException(nameof(lastOffset), "The lookup window is limited to 10,000 offsets.");

        var marker = EncodeIncarnationMarker(expectedIncarnation);
        var target = Encoding.UTF8.GetBytes(publication.Envelope);
        var result = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        ulong next = 0;
        long? match = null;
        cancellationToken.ThrowIfCancellationRequested();
        var consumer = await system.CreateRawConsumer(new RawConsumerConfig(stream)
        {
            OffsetSpec = new OffsetTypeOffset(0),
            MessageHandler = (_, context, message) =>
            {
                if (result.Task.IsCompleted)
                    return Task.CompletedTask;

                try
                {
                    if (context.Offset != next)
                        throw new InvalidDataException("A journal offset in the requested window is missing.");

                    var bytes = message.Data.Contents;
                    if (next == 0)
                    {
                        if (!bytes.ToArray().AsSpan().SequenceEqual(marker))
                            throw new InvalidDataException("The journal stream incarnation does not match.");
                        next++;
                        return Task.CompletedTask;
                    }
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

        try
        {
            var offset = await result.Task.WaitAsync(TimeSpan.FromSeconds(15), cancellationToken);
            return new JournalPosition(expectedIncarnation, stream, offset);
        }
        finally { await consumer.Close(); }
    }

    public static byte[] EncodeIncarnationMarker(Guid incarnation)
    {
        ArgumentOutOfRangeException.ThrowIfEqual(incarnation, Guid.Empty);
        return JsonSerializer.SerializeToUtf8Bytes(new { tx02StreamIncarnation = incarnation });
    }
}
