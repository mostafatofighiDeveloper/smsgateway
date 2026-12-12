using SmsGateway.Application;
using SmsGateway.Domain;
using SmsGateway.Infrastructure;

namespace SmsGateway.Api;

public sealed class SimulatorRoute
{
    public long Id { get; init; }
    public string Name { get; init; } = "";
    public Uri Endpoint { get; init; } = null!;
    public string Token { get; init; } = "";
    public int Capacity { get; init; }
    public int Tps { get; init; }
    public int Priority { get; init; }
    public long CostMinor { get; init; }
    public long[] Customers { get; init; } = [];
}

// One shared catalog per dispatch host. SQL owns eligibility and claims.
public sealed class SimulatorRouter : IDisposable
{
    private readonly HttpClient health = new(new HttpClientHandler { UseProxy=false, AllowAutoRedirect=false })
        { Timeout=TimeSpan.FromSeconds(2), MaxResponseContentBufferSize=8192 };
    private readonly Dictionary<long, SimulatorRoute> routes;
    private readonly string redis;
    private readonly Dictionary<long,SemaphoreSlim> gates;
    private readonly Func<SimulatorRoute,long,bool> allowed;
    private readonly System.Collections.Concurrent.ConcurrentDictionary<(RoutingScope,long), Lazy<RedisReadyQueue>> queues = new();
    private sealed record Stats(string Name, int Remaining);

    public SimulatorRouter(SimulatorRoute[] catalog, string redis, Func<SimulatorRoute,long,bool>? permission = null)
    {
        if (catalog.Length is < 1 or > 32 || catalog.Select(x=>x.Name).Distinct(StringComparer.OrdinalIgnoreCase).Count()!=catalog.Length
            || catalog.Select(x=>x.Endpoint).Distinct().Count()!=catalog.Length)
            throw new InvalidOperationException("Invalid route catalog.");
        foreach (var r in catalog)
        {
            if (r.Capacity is < 1 or > 100000 || r.Tps is < 1 or > 100000 || r.Priority < 0 ||
                r.CostMinor < 0 || string.IsNullOrWhiteSpace(r.Name) || r.Name.Length > 128 ||
                r.Customers.Any(c=>c<=0)) throw new InvalidOperationException("Invalid simulator limits or permissions.");
            using var validation = new IisSimulatorSubmitter(r.Endpoint,r.Token,r.Id);
        }
        routes=catalog.ToDictionary(r=>r.Id);
        gates = catalog.ToDictionary(r=>r.Id,_=>new SemaphoreSlim(1,1));
        allowed = permission ?? ((route,customer)=>route.Customers.Contains(customer));
        this.redis=redis;
    }

    private async Task<int> HeadroomAsync(SimulatorRoute route, CancellationToken token)
    {
        try
        {
            using var response=await health.GetAsync(new Uri(route.Endpoint,"/stats"),token);
            if (!response.IsSuccessStatusCode) return 0;
            var stats=await response.Content.ReadFromJsonAsync<Stats>(token);
            return stats?.Name==route.Name && stats.Remaining>=0 ? route.Capacity-stats.Remaining : 0;
        }
        catch (Exception e) when (!token.IsCancellationRequested &&
            e is HttpRequestException or OperationCanceledException or System.Text.Json.JsonException or IOException)
        { return 0; }
    }

    public async Task<bool> DispatchAsync(string sql, RoutingScope scope,
        Func<SimulatorRoute,SendAttempt,Task> submit, CancellationToken token)
    {
        var due=await new SqlPartScheduler(sql).ReadDueAsync(scope.CustomerId,scope.OwnerId,
            scope.Epoch,10,token);
        if (due.Count==0) return false;
        var available=await Task.WhenAll(routes.Values.Where(x=>allowed(x,scope.CustomerId))
            .Select(async x=>(Route:x,Free:await HeadroomAsync(x,token))));
        var ranked = RouteSelection.Rank(available.Select(x =>
            new RouteCandidate(x.Route.Id, x.Route.Priority, x.Route.CostMinor, x.Free)));
        foreach (var candidate in ranked)
        {
            var route = routes[candidate.AccountId];
            // Serialize admission through HTTP acceptance so stale stats cannot oversubscribe the last slot.
            var gate = gates[route.Id];
            if (!gate.Wait(0)) continue;
            try
            {
                if (await HeadroomAsync(route,token)<=0) continue;
                var queue=queues.GetOrAdd((scope,route.Id), _=>new Lazy<RedisReadyQueue>(()=>
                    new RedisReadyQueue(redis,scope.CustomerId,scope.OwnerId,scope.Epoch,route.Id,route.Tps))).Value;
                await queue.RebuildAsync(due,token);
                if (await queue.TakeAsync(token) is not long part || !due.Contains(part)) continue;
                if (!allowed(route,scope.CustomerId)) continue;
                var attempt=new SendAttempt(Guid.NewGuid(),part,route.Id,scope.Epoch);
                if (!await new SqlSubmitResultStore(sql).ClaimAsync(attempt,1,route.Name,scope.OwnerId,token))
                    return false;
                await submit(route,attempt);
                return true;
            }
            finally { gate.Release(); }
        }
        return false;
    }

    public void Dispose()
    {
        foreach (var queue in queues.Values)
            if (queue.IsValueCreated) queue.Value.Dispose();
        health.Dispose();
    }
}
