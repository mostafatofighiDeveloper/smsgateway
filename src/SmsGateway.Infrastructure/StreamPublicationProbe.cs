using System.Text;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;

namespace SmsGateway.Infrastructure;

public sealed class StreamPublicationProbe(SqlPublishingIdStore ids)
{
    public async Task EnqueueUnconfirmedAsync(Guid eventId, string producerName, string streamName,
        string envelope, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(streamName) || string.IsNullOrWhiteSpace(envelope))
            throw new ArgumentException("Stream and envelope are required.");
        var publishingId = await ids.GetOrAllocateAsync(eventId, producerName, cancellationToken);
        var system = await StreamSystem.Create(new StreamSystemConfig());
        try
        {
            var producer = await DeduplicatingProducer.Create(
                new DeduplicatingProducerConfig(system, streamName, producerName));
            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                await producer.Send((ulong)publishingId, new Message(Encoding.UTF8.GetBytes(envelope)));
            }
            finally { await producer.Close(); }
        }
        finally { await system.Close(); }
    }
}
