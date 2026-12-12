using Microsoft.Data.SqlClient;
using SmsGateway.Application;
using SmsGateway.Domain;
using SmsGateway.Infrastructure;

namespace SmsGateway.Api;

public sealed record DispatchSchedulingOptions(string Sql, long CustomerId, Guid OwnerId, long Epoch,
    long ProviderAccountId, string ProviderAccount, Uri Endpoint, string Token, int BatchSize, int PollMilliseconds,
    string? Redis = null, int ProviderTps = 0);

public static class DispatchSchedulingHosting
{
    public static IServiceCollection AddDispatchScheduling(this IServiceCollection services, IConfiguration configuration)
    {
        var section = configuration.GetSection("DispatchScheduling");
        if (!section.GetValue<bool>("Enabled")) return services;
        if (section.GetSection("Routes").Exists())
        {
            var scopes = section.GetSection("Scopes").Get<RoutingScope[]>() ?? [];
            if (scopes.Length is < 1 or > 32 || scopes.Select(s=>s.CustomerId).Distinct().Count()!=scopes.Length ||
                scopes.Any(s=>s.CustomerId<=0 || s.OwnerId==Guid.Empty || s.Epoch<=0))
                throw new InvalidOperationException("Invalid dispatch scopes.");
            var definitions = section.GetSection("Routes").GetChildren().ToArray();
            var catalog = definitions.Select(d=>d.Get<SimulatorRoute>() ?? throw new InvalidOperationException("Empty route.")).ToArray();
            var permissions = catalog.Select((r,i)=>(r.Id,Section:definitions[i])).ToDictionary(x=>x.Id,x=>x.Section);
            bool Allowed(SimulatorRoute route,long customer)
            {
                var current = permissions[route.Id];
                return long.TryParse(current["Id"],out var id) && id==route.Id && current["Name"]==route.Name &&
                    current.GetSection("Customers").GetChildren().Any(c=>long.TryParse(c.Value,out var value) && value==customer);
            }
            var router = new SimulatorRouter(catalog,
                section["Redis"] ?? throw new InvalidOperationException("Routing requires Redis."), Allowed);
            var sql = configuration.GetConnectionString("SmsGateway") ?? throw new InvalidOperationException("Missing SQL.");
            services.AddSingleton(_=>router);
            services.AddHostedService(sp=>new RoutedWorker(sql, scopes, sp.GetRequiredService<SimulatorRouter>(),
                sp.GetRequiredService<ILogger<RoutedWorker>>()));
            return services;
        }
        var options = new DispatchSchedulingOptions(
            configuration.GetConnectionString("SmsGateway") ?? throw new InvalidOperationException("Dispatch SQL is required."),
            section.GetValue<long>("CustomerId"), section.GetValue<Guid>("OwnerId"), section.GetValue<long>("Epoch"),
            section.GetValue<long>("ProviderAccountId"), section["ProviderAccount"] ?? "",
            Uri.TryCreate(section["Endpoint"], UriKind.Absolute, out var endpoint) ? endpoint : throw new InvalidOperationException("Dispatch endpoint is required."),
            section["Token"] ?? "", section.GetValue<int>("BatchSize"), section.GetValue<int>("PollMilliseconds"),
            section["Redis"], section.GetValue<int>("ProviderTps"));
        if (options.Redis != null || options.ProviderTps != 0)
        {
            if (string.IsNullOrWhiteSpace(options.Redis) || options.ProviderTps is < 1 or > 100000)
                throw new InvalidOperationException("Dispatch Redis and ProviderTps (1–100000) must be configured together.");
        }
        if (options.CustomerId <= 0 || options.OwnerId == Guid.Empty || options.Epoch <= 0 || options.ProviderAccountId <= 0
            || string.IsNullOrWhiteSpace(options.ProviderAccount) || options.ProviderAccount.Length > 128
            || options.BatchSize is < 1 or > 100 || options.PollMilliseconds is < 100 or > 60_000)
            throw new InvalidOperationException("Dispatch scope and bounds are invalid.");
        // The adapter validates loopback, token and exact /submit path before the worker starts.
        using (new IisSimulatorSubmitter(options.Endpoint, options.Token, options.ProviderAccountId)) { }
        services.AddSingleton(options);
        services.AddHostedService<DispatchSchedulingWorker>();
        return services;
    }
}

internal sealed class DispatchSchedulingWorker(DispatchSchedulingOptions options, ILogger<DispatchSchedulingWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var schedule = new SqlPartScheduler(options.Sql);
        using var queue = options.Redis is null ? null : new RedisReadyQueue(options.Redis,
            options.CustomerId, options.OwnerId, options.Epoch, options.ProviderAccountId, options.ProviderTps);
        var store = new SqlSubmitResultStore(options.Sql);
        using var provider = new IisSimulatorSubmitter(options.Endpoint, options.Token, options.ProviderAccountId);
        var processor = new SubmitResultProcessor(store, provider);
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var due = await schedule.ReadDueAsync(options.CustomerId, options.OwnerId, options.Epoch,
                    options.BatchSize, stoppingToken);
                if (queue != null) await queue.RebuildAsync(due, stoppingToken);
                for (var index = 0; index < due.Count; index++)
                {
                    stoppingToken.ThrowIfCancellationRequested();
                    var candidate = queue == null ? due[index] : await queue.TakeAsync(stoppingToken);
                    if (candidate is not long partId || !due.Contains(partId)) break;
                    var attempt = new SendAttempt(Guid.NewGuid(), partId, options.ProviderAccountId, options.Epoch);
                    try
                    {
                        if (!await store.ClaimAsync(attempt, 1, options.ProviderAccount, options.OwnerId, stoppingToken))
                            continue;
                        await processor.SubmitAsync(attempt, 1, options.ProviderAccount, options.OwnerId, stoppingToken);
                    }
                    catch (SqlException error) when (error.Number is 51069 or 51080 or 51084 or 51085 or 51086)
                    {
                        logger.LogInformation("Dispatch candidate {PartId} became ineligible ({Number}).", partId, error.Number);
                    }
                }
            }
            catch (Exception error) when (error is StackExchange.Redis.RedisException or TimeoutException)
            {
                logger.LogWarning("Dispatch queue unavailable. Waiting for the next SQL rebuild.");
            }
            catch (SqlException error)
            {
                logger.LogWarning("Dispatch scheduler SQL unavailable ({Number}); retrying.", error.Number);
            }
            await Task.Delay(options.PollMilliseconds, stoppingToken);
        }
    }
}

public sealed record RoutingScope(long CustomerId, Guid OwnerId, long Epoch);

internal sealed class RoutedWorker(string sql, RoutingScope[] scopes, SimulatorRouter router,
    ILogger<RoutedWorker> logger) : BackgroundService
{
    protected override Task ExecuteAsync(CancellationToken token) =>
        Task.WhenAll(scopes.Select(scope => RunAsync(scope, token)));

    private async Task RunAsync(RoutingScope scope, CancellationToken token)
    {
        var store = new SqlSubmitResultStore(sql);
        while (!token.IsCancellationRequested)
        {
            try
            {
                if (await router.DispatchAsync(sql, scope, async (route, attempt) =>
                {
                    using var adapter = new IisSimulatorSubmitter(route.Endpoint, route.Token, route.Id);
                    await new SubmitResultProcessor(store, adapter).SubmitAsync(attempt, 1, route.Name, scope.OwnerId, token);
                }, token)) continue;
            }
            catch (Exception ex) when (ex is SqlException or StackExchange.Redis.RedisException or TimeoutException)
            {
                logger.LogWarning("Dispatch paused for customer {Customer}: {Failure}", scope.CustomerId, ex.GetType().Name);
            }
            await Task.Delay(250, token);
        }
    }
}
