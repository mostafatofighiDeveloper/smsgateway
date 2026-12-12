using Microsoft.Data.SqlClient;
using SmsGateway.Infrastructure;

namespace SmsGateway.Api;

public static class SettlementHosting
{
    public static IServiceCollection AddSettlement(this IServiceCollection services, IConfiguration configuration)
    {
        if (!configuration.GetValue<bool>("Settlement:Enabled")) return services;
        var scope = configuration.GetValue<long?>("Settlement:CustomerId");
        if (scope is <= 0) throw new InvalidOperationException("Invalid settlement customer scope.");
        services.AddSingleton(new SqlSettlementPump(configuration.GetConnectionString("SmsGateway")
            ?? throw new InvalidOperationException("The settlement SQL connection is required."), scope));
        services.AddHostedService<SettlementWorker>();
        return services;
    }
}

internal sealed class SettlementWorker(SqlSettlementPump pump, ILogger<SettlementWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                if (await pump.RunOnceAsync(stoppingToken)) continue;
            }
            catch (SqlException error)
            {
                logger.LogWarning("Settlement queue processing will retry after SQL error {Number}.", error.Number);
            }
            await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
        }
    }
}
