using System.Text;
using RabbitMQ.Client;
using SmsGateway.Application;

namespace SmsGateway.Infrastructure;

public sealed class RabbitConfirmedJournal(string host, string queueName) : IConfirmedJournal
{
    // Quorum queue is the initial durable journal experiment. The position is
    // the stable event identity until a stream offset protocol is proven.
    public async Task<JournalPosition> AppendConfirmedAsync(
        PublicationEvent publication, CancellationToken cancellationToken)
    {
        var factory = new ConnectionFactory { HostName = host };
        await using var connection = await factory.CreateConnectionAsync(cancellationToken);
        var options = new CreateChannelOptions(publisherConfirmationsEnabled: true,
            publisherConfirmationTrackingEnabled: true);
        await using var channel = await connection.CreateChannelAsync(options, cancellationToken);
        await channel.QueueDeclareAsync(queueName, durable: true, exclusive: false,
            autoDelete: false, arguments: new Dictionary<string, object?>
            {
                ["x-queue-type"] = "quorum"
            }, cancellationToken: cancellationToken);
        var properties = new BasicProperties
        {
            Persistent = true,
            MessageId = publication.EventId.ToString("D"),
            ContentType = "application/json",
            Type = publication.EventType
        };
        await channel.BasicPublishAsync(exchange: "", routingKey: queueName,
            mandatory: true, basicProperties: properties,
            body: Encoding.UTF8.GetBytes(publication.Envelope), cancellationToken: cancellationToken);
        throw new NotSupportedException("A quorum confirm does not provide a stable stream position or deduplication proof.");
    }
}
