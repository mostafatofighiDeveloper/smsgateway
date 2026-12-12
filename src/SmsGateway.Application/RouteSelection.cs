namespace SmsGateway.Application;

public readonly record struct RouteCandidate(long AccountId, int Priority, long CostMinor, int FreeCapacity);

public static class RouteSelection
{
    // Only authorized accounts enter the ranking. A failed health probe contributes zero capacity.
    public static IEnumerable<RouteCandidate> Rank(IEnumerable<RouteCandidate> authorized) =>
        authorized.Where(x => x.FreeCapacity > 0)
            .OrderBy(x => x.Priority)
            .ThenBy(x => x.CostMinor)
            .ThenByDescending(x => x.FreeCapacity)
            .ThenBy(x => x.AccountId);
}
