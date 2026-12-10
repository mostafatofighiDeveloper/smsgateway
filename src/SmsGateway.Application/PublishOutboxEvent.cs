namespace SmsGateway.Application;

public sealed record PublicationEvent(Guid EventId, string EventType, int SchemaVersion, string Envelope);
public sealed record JournalPosition(Guid Incarnation, string Partition, long Offset);

public interface IPublicationStore
{
    Task<PublicationEvent?> ReadPendingAsync(Guid eventId, CancellationToken cancellationToken);
    Task ConfirmAsync(Guid eventId, JournalPosition position, CancellationToken cancellationToken);
}

public interface IConfirmedJournal
{
    // A replay of this stable event ID must resolve to its original position.
    // Unknown, failed, or unroutable writes must throw without returning a position.
    Task<JournalPosition> AppendConfirmedAsync(PublicationEvent publication, CancellationToken cancellationToken);
}

public sealed class PublishOutboxEvent(IPublicationStore store, IConfirmedJournal journal)
{
    public async Task<bool> ExecuteAsync(Guid eventId, CancellationToken cancellationToken)
    {
        var publication = await store.ReadPendingAsync(eventId, cancellationToken);
        if (publication is null)
            return false;

        if (publication.EventId != eventId || publication.SchemaVersion <= 0 || string.IsNullOrWhiteSpace(publication.Envelope))
            throw new InvalidOperationException("Invalid persisted outbox event.");

        var position = await journal.AppendConfirmedAsync(publication, cancellationToken);
        if (position.Incarnation == Guid.Empty || position.Offset < 0
            || string.IsNullOrWhiteSpace(position.Partition) || position.Partition.Length > 128)
            throw new InvalidOperationException("Journal returned an invalid confirmed position.");

        await store.ConfirmAsync(publication.EventId, position, cancellationToken);
        return true;
    }
}
