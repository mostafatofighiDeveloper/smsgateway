using System.Text;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;

namespace SmsGateway.Infrastructure;

public sealed class StreamPublicationProbe(SqlPublishingIdStore ids)
{
    public async Task<long> SendConfirmedAsync(Guid eventId, string producerName, string streamName,
        string envelope, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(streamName) || string.IsNullOrWhiteSpace(envelope))
            throw new ArgumentException("Stream and envelope are required.");
        await using var producerLock = await ids.AcquireProducerAsync(producerName, cancellationToken);
        var publishingId = await ids.GetOrAllocateAsync(eventId, producerName, streamName, cancellationToken);
        var system = await StreamSystem.Create(new StreamSystemConfig());
        try
        {
            var confirmation = new TaskCompletionSource<MessagesConfirmation>(TaskCreationOptions.RunContinuationsAsynchronously);
            var config = new DeduplicatingProducerConfig(system, streamName, producerName)
            {
                ConfirmationHandler = result =>
                {
                    if (result.PublishingId == (ulong)publishingId)
                        confirmation.TrySetResult(result);
                    return Task.CompletedTask;
                }
            };
            var producer = await DeduplicatingProducer.Create(
                config);
            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                await producer.Send((ulong)publishingId, new Message(Encoding.UTF8.GetBytes(envelope)));
                var result = await confirmation.Task.WaitAsync(TimeSpan.FromSeconds(30), cancellationToken);
                if (result.Status != ConfirmationStatus.Confirmed || result.Stream != streamName)
                    throw new InvalidOperationException($"Stream publication was not confirmed: {result.Status}.");
                return publishingId;
            }
            finally { await producer.Close(); }
        }
        finally { await system.Close(); }
    }
}
