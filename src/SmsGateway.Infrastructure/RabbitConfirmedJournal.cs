using SmsGateway.Application;

namespace SmsGateway.Infrastructure;

public sealed class RabbitConfirmedJournal : IConfirmedJournal
{
    public Task<JournalPosition> AppendConfirmedAsync(
        PublicationEvent publication, CancellationToken cancellationToken) =>
        throw new NotSupportedException(
            "A stable producer identity and replay position are required before publication.");
}
