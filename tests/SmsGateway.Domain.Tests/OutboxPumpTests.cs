using SmsGateway.Application;

namespace SmsGateway.Domain.Tests;

public sealed class OutboxPumpTests
{
    [Fact]
    public async Task UnknownJournalResultLeavesEventPendingForRetry()
    {
        var id = Guid.NewGuid();
        var store = new Store(id);
        var journal = new Journal { Fail = true };
        var pump = new OutboxPump(store, new PublishOutboxEvent(store, journal));

        await Assert.ThrowsAsync<IOException>(() => pump.RunOnceAsync(10, default));
        Assert.Equal(0, store.Confirmations);
        Assert.Equal(id, store.PendingId);
    }

    [Fact]
    public async Task ConfirmedEventIsRemovedFromNextPass()
    {
        var id = Guid.NewGuid();
        var store = new Store(id);
        var journal = new Journal();
        var pump = new OutboxPump(store, new PublishOutboxEvent(store, journal));

        Assert.Equal(1, await pump.RunOnceAsync(10, default));
        Assert.Equal(0, await pump.RunOnceAsync(10, default));
        Assert.Equal(1, store.Confirmations);
        Assert.Equal(id, journal.LastEventId);
    }

    [Fact]
    public async Task UnknownConfirmationStopsBeforeLaterEvents()
    {
        var first = Guid.NewGuid();
        var second = Guid.NewGuid();
        var store = new OrderedStore(first, second);
        var journal = new Journal { Fail = true };
        await Assert.ThrowsAsync<IOException>(() =>
            new OutboxPump(store, new PublishOutboxEvent(store, journal)).RunOnceAsync(10, default));
        Assert.Equal(first, journal.LastEventId);
        Assert.Empty(store.Confirmed);
    }

    [Fact]
    public async Task InvalidJournalPositionLeavesEventPending()
    {
        var id = Guid.NewGuid();
        var store = new Store(id);
        var journal = new InvalidJournal();

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            new OutboxPump(store, new PublishOutboxEvent(store, journal)).RunOnceAsync(10, default));

        Assert.Equal(id, store.PendingId);
        Assert.Equal(0, store.Confirmations);
    }

    private sealed class InvalidJournal : IConfirmedJournal
    {
        public Task<JournalPosition> AppendConfirmedAsync(PublicationEvent publication, CancellationToken token) =>
            Task.FromResult(new JournalPosition(Guid.Empty, "test", 0));
    }

    private sealed class OrderedStore(params Guid[] ids) : IPublicationStore, IPendingOutbox
    {
        public List<Guid> Confirmed { get; } = [];
        public Task<IReadOnlyList<Guid>> ReadPendingIdsAsync(int limit, CancellationToken token) =>
            Task.FromResult<IReadOnlyList<Guid>>(ids);
        public Task<PublicationEvent?> ReadPendingAsync(Guid eventId, CancellationToken token) =>
            Task.FromResult<PublicationEvent?>(new PublicationEvent(eventId, "AdmissionRecorded", 1, "{}"));
        public Task ConfirmAsync(Guid eventId, JournalPosition position, CancellationToken token)
        {
            Confirmed.Add(eventId);
            return Task.CompletedTask;
        }
    }
    private sealed class Store(Guid id) : IPublicationStore, IPendingOutbox
    {
        public Guid? PendingId { get; private set; } = id;
        public int Confirmations { get; private set; }
        public Task<IReadOnlyList<Guid>> ReadPendingIdsAsync(int limit, CancellationToken token) =>
            Task.FromResult<IReadOnlyList<Guid>>(PendingId is { } current ? [current] : []);
        public Task<PublicationEvent?> ReadPendingAsync(Guid eventId, CancellationToken token) =>
            Task.FromResult<PublicationEvent?>(PendingId == eventId
                ? new(eventId, "AdmissionRecorded", 1, "{}") : null);
        public Task ConfirmAsync(Guid eventId, JournalPosition position, CancellationToken token)
        {
            Assert.Equal(PendingId, eventId);
            PendingId = null;
            Confirmations++;
            return Task.CompletedTask;
        }
    }

    private sealed class Journal : IConfirmedJournal
    {
        public bool Fail { get; init; }
        public Guid? LastEventId { get; private set; }
        public Task<JournalPosition> AppendConfirmedAsync(PublicationEvent publication, CancellationToken token)
        {
            LastEventId = publication.EventId;
            if (Fail) throw new IOException("Confirmation unknown");
            return Task.FromResult(new JournalPosition(Guid.NewGuid(), "test", 0));
        }
    }
}
