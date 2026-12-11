using System.Buffers;
using System.Text;
using System.Text.Json;
using RabbitMQ.Stream.Client;
using SmsGateway.Application;

namespace SmsGateway.Infrastructure;

public sealed class StreamEventPositionReader(StreamSystem system)
{
    public Task<JournalPosition> ResolveAsync(string stream, Guid expectedIncarnation, PublicationEvent publication,
        long lastOffset, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(lastOffset, 1);
        if (lastOffset >= 10_000)
            throw new ArgumentOutOfRangeException(nameof(lastOffset), "The lookup window is limited to 10,000 offsets.");
        return ScanAsync(stream, expectedIncarnation, publication, lastOffset, null, cancellationToken);
    }

    public Task<JournalPosition> ResolveThroughBarrierAsync(string stream, Guid expectedIncarnation,
        PublicationEvent publication, Guid barrier, CancellationToken token) =>
        ResolveThroughBarrierAsync(stream, expectedIncarnation, publication, barrier, null, token);

    internal Task<JournalPosition> ResolveThroughBarrierAsync(string stream, Guid expectedIncarnation,
        PublicationEvent publication, Guid barrier, long? cutoverBarrierOffset, CancellationToken token)
    {
        ArgumentOutOfRangeException.ThrowIfEqual(barrier, Guid.Empty);
        return ScanAsync(stream, expectedIncarnation, publication, null, barrier, token,
            cutoverBarrierOffset: cutoverBarrierOffset);
    }

    public async Task VerifyIncarnationAsync(string stream, Guid expectedIncarnation, CancellationToken token)
        => await ScanAsync(stream, expectedIncarnation, null, null, null, token);

    internal async Task VerifyPublicationPrefixAsync(string stream, Guid incarnation,
        IReadOnlyDictionary<long, byte[]> publications, CancellationToken token, long? cutoverBarrierOffset = null)
    {
        var last = publications.Keys.Max();
        await ScanAsync(stream, incarnation, null, last + 1, null, token, publications, cutoverBarrierOffset);
    }

    internal async Task VerifyLastUserOffsetAsync(string stream, long expectedOffset, CancellationToken token)
    {
        if (await ReadLastUserOffsetAsync(stream, token) != (ulong)expectedOffset)
            throw new InvalidDataException("The destination has user data after the verified closing barrier or its tail changed.");
    }

    internal async Task<int> ReadPhysicalSlotsAsync(string stream, CancellationToken token)
    {
        var userTail = await ReadLastUserOffsetAsync(stream, token);
        token.ThrowIfCancellationRequested();
        var stats = await system.StreamStats(stream);
        if (stats.FirstOffset() != 0)
            throw new InvalidDataException("The Stream no longer retains its original physical offset range.");
        // A tracking delta or snapshot occupies one slot; user chunks can occupy more.
        return checked((int)(Math.Max(userTail, stats.CommittedChunkId()) + 1));
    }

    internal async Task VerifyHistoricalSourceAsync(string stream, Guid incarnation,
        IReadOnlyDictionary<long, byte[]> publications, CancellationToken token)
    {
        // The original TX14 source could retain lookup barriers from retries after its last publication.
        var tail = await ReadLastUserOffsetAsync(stream, token);
        if (tail < (ulong)publications.Keys.Max() + 1 || tail >= 10_000)
            throw new InvalidDataException("The archived source tail is incomplete or exceeds the TX14 lookup window.");
        await ScanAsync(stream, incarnation, null, (long)tail, null, token, publications);
        if (await ReadLastUserOffsetAsync(stream, token) != tail)
            throw new InvalidDataException("The archived source changed during reconstruction.");
    }

    internal async Task<ulong> ReadLastUserOffsetAsync(string stream, CancellationToken token)
    {
        var result = new TaskCompletionSource<ulong>(TaskCreationOptions.RunContinuationsAsynchronously);
        token.ThrowIfCancellationRequested();
        var consumer = await system.CreateRawConsumer(new RawConsumerConfig(stream)
        {
            OffsetSpec = new OffsetTypeLast(),
            MessageHandler = (_, context, _) =>
            {
                // Last starts at the last user chunk, even when tracking data was appended later.
                result.TrySetResult(context.ChunkId + (ulong)context.ChunkMessagesCount - 1);
                return Task.CompletedTask;
            },
            ConnectionClosedHandler = _ =>
            {
                result.TrySetException(new IOException("The journal consumer disconnected during tail verification."));
                return Task.CompletedTask;
            }
        });
        try { return await result.Task.WaitAsync(TimeSpan.FromSeconds(15), token); }
        finally { await consumer.Close(); }
    }

    private async Task<JournalPosition> ScanAsync(string stream, Guid expectedIncarnation, PublicationEvent? publication,
        long? lastOffset, Guid? barrier, CancellationToken cancellationToken,
        IReadOnlyDictionary<long, byte[]>? prefix = null, long? cutoverBarrierOffset = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stream);
        var marker = EncodeIncarnationMarker(expectedIncarnation);
        var target = publication is null ? [] : Encoding.UTF8.GetBytes(publication.Envelope);
        var result = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        ulong next = 0;
        long? match = null;
        var required = new Queue<long>((prefix?.Keys ?? Enumerable.Empty<long>()).Order());
        cancellationToken.ThrowIfCancellationRequested();
        var consumer = await system.CreateRawConsumer(new RawConsumerConfig(stream)
        {
            OffsetSpec = new OffsetTypeOffset(0),
            MessageHandler = (consumerInstance, context, message) =>
            {
                if (result.Task.IsCompleted)
                    return Task.CompletedTask;

                try
                {
                    // The unfiltered broker subscription omits tracking chunks. A completed TX14
                    // destination can jump between user chunks only beyond its verified seal.
                    if (context.Offset != next && !IsTrackingGap(context, next, cutoverBarrierOffset))
                        throw new InvalidDataException("A journal offset in the requested window is missing.");
                    var offset = context.Offset;
                    if (offset >= 10_000)
                        throw new InvalidDataException("The lookup exceeded the 10,000 offset limit.");
                    next = offset + 1;

                    var bytes = message.Data.Contents;
                    if (offset == 0)
                    {
                        if (!bytes.ToArray().AsSpan().SequenceEqual(marker))
                            throw new InvalidDataException("The journal stream incarnation does not match.");
                        if (publication is null && prefix is null)
                            result.TrySetResult(0);
                        return Task.CompletedTask;
                    }
                    if (prefix is not null)
                    {
                        if (offset > (ulong?)lastOffset || (required.TryPeek(out var expectedPosition)
                            && (ulong)expectedPosition < offset))
                            throw new InvalidDataException("A confirmed publication is missing from the journal prefix.");
                        if (prefix.TryGetValue((long)offset, out var expected))
                        {
                            if (!bytes.ToArray().AsSpan().SequenceEqual(expected))
                                throw new InvalidDataException("Stream payload differs from the confirmed SQL publication.");
                            required.Dequeue();
                        }
                        else
                        {
                            using var entry = JsonDocument.Parse(bytes);
                            if (!entry.RootElement.TryGetProperty("tx02LookupBarrier", out var markerId)
                                || markerId.ValueKind != JsonValueKind.String || !markerId.TryGetGuid(out var markerGuid)
                                || !bytes.ToArray().AsSpan().SequenceEqual(EncodeLookupBarrier(markerGuid)))
                                throw new InvalidDataException("Unexpected event or missing barrier in the verified stream prefix.");
                        }
                        if (offset == (ulong?)lastOffset) result.TrySetResult((long)offset);
                        return Task.CompletedTask;
                    }
                    using var envelope = JsonDocument.Parse(bytes);
                    var isBarrier = envelope.RootElement.TryGetProperty("tx02LookupBarrier", out var barrierProperty)
                        && barrierProperty.ValueKind == JsonValueKind.String
                        && barrierProperty.TryGetGuid(out _);
                    if (offset == (ulong?)cutoverBarrierOffset && (!isBarrier
                        || !bytes.ToArray().AsSpan().SequenceEqual(EncodeLookupBarrier(barrierProperty.GetGuid()))))
                        throw new InvalidDataException("The verified cutover closing barrier is missing.");
                    if (isBarrier)
                    {
                        if (barrierProperty.GetGuid() == barrier || offset == (ulong?)lastOffset)
                            Complete();
                        return Task.CompletedTask;
                    }
                    if (!envelope.RootElement.TryGetProperty("eventId", out var id)
                        || id.ValueKind != JsonValueKind.String || !id.TryGetGuid(out var eventId))
                        throw new InvalidDataException("A journal event has no valid event ID.");

                    if (eventId == publication!.EventId)
                    {
                        if (cutoverBarrierOffset is long closingOffset && offset <= (ulong)closingOffset)
                            throw new InvalidDataException("The new publication was found inside the imported TX14 history.");
                        if (!bytes.ToArray().AsSpan().SequenceEqual(target))
                            throw new InvalidDataException("The journal contains conflicting content for this event.");
                        if (match is not null)
                            throw new InvalidDataException("The journal contains this event more than once in the window.");
                        match = checked((long)offset);
                    }

                    if (offset == (ulong?)lastOffset)
                        Complete();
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

        void Complete()
        {
            if (match is long offset)
                result.TrySetResult(offset);
            else
                result.TrySetException(new InvalidDataException("The event is absent from the requested window."));
        }
    }

    public static byte[] EncodeIncarnationMarker(Guid incarnation)
    {
        ArgumentOutOfRangeException.ThrowIfEqual(incarnation, Guid.Empty);
        return JsonSerializer.SerializeToUtf8Bytes(new { tx02StreamIncarnation = incarnation });
    }

    public static byte[] EncodeLookupBarrier(Guid barrier) =>
        JsonSerializer.SerializeToUtf8Bytes(new { tx02LookupBarrier = barrier });

    internal static bool IsTrackingGap(MessageContext context, ulong next, long? cutoverBarrierOffset) =>
        cutoverBarrierOffset is long seal && next > (ulong)seal
        && context.Offset > next && context.Offset == context.ChunkId;
}
