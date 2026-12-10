using SmsGateway.Application;

namespace SmsGateway.Domain.Tests;

public sealed class SimulatedThreeHostJournalTests
{
    [Fact]
    public async Task LostConfirmationAndLeaderFailureReplayOneLogicalEvent()
    {
        var eventId = Guid.NewGuid();
        var store = new SimulatedOutbox(eventId);
        var cluster = new ThreeHostJournal();
        var pump = new OutboxPump(store, new PublishOutboxEvent(store, cluster));

        cluster.DropNextConfirmation();
        await Assert.ThrowsAsync<IOException>(() => pump.RunOnceAsync(1, default));
        Assert.Equal([eventId], store.Pending);
        Assert.Empty(store.Positions);
        Assert.All(cluster.Hosts, host => Assert.Equal([eventId], host.Events));

        cluster.StopHost(0);
        Assert.Equal(1, await pump.RunOnceAsync(1, default));
        Assert.Equal(new JournalPosition(cluster.Incarnation, "simulated", 0), store.Positions[eventId]);
        Assert.Equal(1, store.ConfirmationCount);

        cluster.RestartAndCatchUp(0);
        Assert.All(cluster.Hosts, host => Assert.Equal([eventId], host.Events));
        Assert.Empty(store.Pending);
        Assert.Equal(0, await pump.RunOnceAsync(1, default));
    }

    [Fact]
    public async Task MinorityPartitionAndSecondHostFailureStopUntilQuorumReturns()
    {
        var first = Guid.NewGuid();
        var second = Guid.NewGuid();
        var store = new SimulatedOutbox(first, second);
        var cluster = new ThreeHostJournal();
        var pump = new OutboxPump(store, new PublishOutboxEvent(store, cluster));

        cluster.PartitionFirstHost();
        cluster.ConnectProducerToMinority();
        await Assert.ThrowsAsync<IOException>(() => pump.RunOnceAsync(1, default));
        Assert.All(cluster.Hosts, host => Assert.Empty(host.Events));
        Assert.Equal([first, second], store.Pending);

        cluster.ConnectProducerToMajority();
        Assert.Equal(1, await pump.RunOnceAsync(1, default));
        Assert.Equal(new JournalPosition(cluster.Incarnation, "simulated", 0), store.Positions[first]);

        cluster.StopHost(1);
        await Assert.ThrowsAsync<IOException>(() => pump.RunOnceAsync(1, default));
        Assert.Equal([second], store.Pending);
        Assert.False(store.Positions.ContainsKey(second));

        cluster.RestartAndCatchUp(1);
        Assert.Equal(1, await pump.RunOnceAsync(1, default));
        cluster.HealPartition();
        Assert.Equal(new JournalPosition(cluster.Incarnation, "simulated", 1), store.Positions[second]);
        Assert.Equal(2, store.ConfirmationCount);
        Assert.All(cluster.Hosts, host => Assert.Equal([first, second], host.Events));
    }

    [Fact]
    public async Task SqlConfirmationCutThenHostFailureAndPartitionRecoverWithoutDuplicate()
    {
        var eventId = Guid.NewGuid();
        var store = new SimulatedOutbox(eventId) { SqlAvailable = false };
        var cluster = new ThreeHostJournal();
        var pump = new OutboxPump(store, new PublishOutboxEvent(store, cluster));

        await Assert.ThrowsAsync<IOException>(() => pump.RunOnceAsync(1, default));
        Assert.Equal([eventId], store.Pending);
        Assert.Empty(store.Positions);
        Assert.All(cluster.Hosts, host => Assert.Equal([eventId], host.Events));

        cluster.StopHost(0);
        cluster.PartitionFirstHost();
        cluster.ConnectProducerToMinority();
        store.SqlAvailable = true;
        await Assert.ThrowsAsync<IOException>(() => pump.RunOnceAsync(1, default));
        Assert.Equal([eventId], store.Pending);

        cluster.ConnectProducerToMajority();
        Assert.Equal(1, await pump.RunOnceAsync(1, default));
        Assert.Equal(new JournalPosition(cluster.Incarnation, "simulated", 0), store.Positions[eventId]);
        cluster.HealPartition();
        cluster.RestartAndCatchUp(0);
        Assert.All(cluster.Hosts, host => Assert.Equal([eventId], host.Events));
        Assert.Empty(store.Pending);
        Assert.Equal(1, store.ConfirmationCount);
    }

    private sealed class SimulatedOutbox(params Guid[] ids) : IPendingOutbox, IPublicationStore
    {
        private readonly List<Guid> pending = [.. ids];
        public IReadOnlyList<Guid> Pending => pending;
        public Dictionary<Guid, JournalPosition> Positions { get; } = [];
        public int ConfirmationCount { get; private set; }
        public bool SqlAvailable { get; set; } = true;

        public Task<IReadOnlyList<Guid>> ReadPendingIdsAsync(int limit, CancellationToken token) =>
            Task.FromResult<IReadOnlyList<Guid>>(pending.Take(limit).ToArray());

        public Task<PublicationEvent?> ReadPendingAsync(Guid eventId, CancellationToken token) =>
            Task.FromResult<PublicationEvent?>(pending.Contains(eventId)
                ? new(eventId, "AdmissionRecorded", 1, eventId.ToString("N")) : null);

        public Task ConfirmAsync(Guid eventId, JournalPosition position, CancellationToken token)
        {
            if (!SqlAvailable) throw new IOException("SQL confirmation is unavailable.");
            if (!pending.Remove(eventId) || !Positions.TryAdd(eventId, position))
                throw new InvalidOperationException("An Outbox event was confirmed twice.");
            ConfirmationCount++;
            return Task.CompletedTask;
        }
    }

    private sealed class ThreeHostJournal : IConfirmedJournal
    {
        public Guid Incarnation { get; } = Guid.NewGuid();
        public Host[] Hosts { get; } = [new(), new(), new()];
        private int producerGroup = 1;
        private bool dropConfirmation;

        public void DropNextConfirmation() => dropConfirmation = true;
        public void StopHost(int index) => Hosts[index].Running = false;
        public void PartitionFirstHost()
        {
            Hosts[0].Group = 1;
            Hosts[1].Group = 2;
            Hosts[2].Group = 2;
        }
        public void ConnectProducerToMinority() => producerGroup = 1;
        public void ConnectProducerToMajority() => producerGroup = 2;
        public void HealPartition()
        {
            var committed = Hosts.MaxBy(host => host.Events.Count)!.Events.ToArray();
            foreach (var host in Hosts)
            {
                host.Group = 1;
                host.Events.Clear();
                host.Events.AddRange(committed);
            }
            producerGroup = 1;
        }
        public void RestartAndCatchUp(int index)
        {
            var host = Hosts[index];
            var source = Hosts.Where(other => other.Running && other.Group == host.Group)
                .MaxBy(other => other.Events.Count)
                ?? throw new InvalidOperationException("No surviving replica can catch up the host.");
            host.Events.Clear();
            host.Events.AddRange(source.Events);
            host.Running = true;
        }

        public Task<JournalPosition> AppendConfirmedAsync(PublicationEvent publication, CancellationToken token)
        {
            var quorum = Hosts.Where(host => host.Running && host.Group == producerGroup).ToArray();
            if (quorum.Length < 2) throw new IOException("No reachable majority of three hosts.");
            var leader = quorum.MaxBy(host => host.Events.Count)!;
            var offset = leader.Events.IndexOf(publication.EventId);
            if (offset < 0)
            {
                offset = leader.Events.Count;
                foreach (var host in quorum)
                {
                    if (host.Events.Count != offset)
                        throw new InvalidOperationException("Replica catch-up must finish before publication.");
                    host.Events.Add(publication.EventId);
                }
            }
            var position = new JournalPosition(Incarnation, "simulated", offset);
            if (dropConfirmation)
            {
                dropConfirmation = false;
                throw new IOException("The quorum appended, but the confirmation was lost.");
            }
            return Task.FromResult(position);
        }
    }

    private sealed class Host
    {
        public bool Running { get; set; } = true;
        public int Group { get; set; } = 1;
        public List<Guid> Events { get; } = [];
    }
}
