using System.Text;
using RabbitMQ.Stream.Client;
using SmsGateway.Application;

namespace SmsGateway.Infrastructure;

// Bound to one provisioned publisher and one generation credential. The host chooses whether to run the relay.
public sealed class RabbitConfirmedJournal(string producerName, StreamSystemConfig broker,
    SqlPublishingIdStore publishingIds, SqlStreamPublisherAuthorityStore authorities, SqlStreamRelayBudget budget) : IConfirmedJournal
{
    public async Task<JournalPosition> AppendConfirmedAsync(PublicationEvent publication, CancellationToken cancellationToken)
    {
        await using var owner = await publishingIds.AcquireProducerAsync(producerName, cancellationToken);
        var authority = await authorities.ReadActiveStreamAsync(producerName, cancellationToken)
            ?? throw new InvalidOperationException("The publisher has no active, registered stream incarnation.");
        if (broker.UserName != RabbitMqPublisherHandoff.OwnerUser(authority.ScopeId, authority.Generation)
            || broker.VirtualHost != authority.VirtualHost)
            throw new InvalidOperationException("The configured broker account does not match the active publisher generation.");

        var system = await StreamSystem.Create(broker);
        try
        {
            var reader = new StreamEventPositionReader(system);
            await reader.VerifyIncarnationAsync(authority.Stream, authority.Incarnation, cancellationToken);
            int? physicalSlots = authority.CutoverBarrierOffset is null ? null
                : await reader.ReadPhysicalSlotsAsync(authority.Stream, cancellationToken);
            var payload = Encoding.UTF8.GetBytes(publication.Envelope);
            await budget.ReserveAttemptAsync(producerName, authority, publication.EventId, physicalSlots, payload.Length,
                cancellationToken);
            var id = await publishingIds.GetOrAllocateAsync(publication.EventId, producerName,
                authority.Stream, cancellationToken);
            await SendConfirmedAsync(system, authority.Stream, producerName, (ulong)id,
                payload, cancellationToken);

            // A confirmed append from an unnamed publisher bounds the lookup without advancing the event sequence.
            var barrier = Guid.NewGuid();
            await SendConfirmedAsync(system, authority.Stream, null, 1,
                StreamEventPositionReader.EncodeLookupBarrier(barrier), cancellationToken);
            var position = await reader.ResolveThroughBarrierAsync(authority.Stream, authority.Incarnation,
                publication, barrier, authority.CutoverBarrierOffset, cancellationToken);
            if (await authorities.ReadActiveStreamAsync(producerName, cancellationToken) != authority)
                throw new InvalidOperationException("Publisher authority changed before the journal position was resolved.");
            return position;
        }
        finally { await system.Close(); }
    }

    private static async Task SendConfirmedAsync(StreamSystem system, string stream, string? reference,
        ulong id, byte[] payload, CancellationToken token)
    {
        var completion = new TaskCompletionSource<Confirmation>(TaskCreationOptions.RunContinuationsAsynchronously);
        var producer = await system.CreateRawProducer(new RawProducerConfig(stream)
        {
            Reference = reference,
            ConfirmHandler = response =>
            {
                if (response.PublishingId == id)
                    completion.TrySetResult(response);
            },
            ConnectionClosedHandler = _ =>
            {
                completion.TrySetException(new IOException("The publisher disconnected before confirmation."));
                return Task.CompletedTask;
            }
        });
        try
        {
            token.ThrowIfCancellationRequested();
            await producer.Send(id, new Message(payload));
            var response = await completion.Task.WaitAsync(TimeSpan.FromSeconds(15), token);
            if (response.Code != ResponseCode.Ok || response.Stream != stream)
                throw new IOException($"The stream append was not confirmed: {response.Code}.");
        }
        finally { await producer.Close(); }
    }
}
