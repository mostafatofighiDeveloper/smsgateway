namespace SmsGateway.Application;

public interface IPendingOutbox
{
    Task<IReadOnlyList<Guid>> ReadPendingIdsAsync(int limit, CancellationToken cancellationToken);
}

public sealed class OutboxPump(IPendingOutbox pending, PublishOutboxEvent publisher)
{
    public async Task<int> RunOnceAsync(int limit, CancellationToken cancellationToken)
    {
        if (limit is < 1 or > 1000) throw new ArgumentOutOfRangeException(nameof(limit));
        var ids = await pending.ReadPendingIdsAsync(limit, cancellationToken);
        var published = 0;
        foreach (var id in ids)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (await publisher.ExecuteAsync(id, cancellationToken)) published++;
        }
        return published;
    }
}
