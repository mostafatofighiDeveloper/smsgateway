using Microsoft.Data.SqlClient;
using SmsGateway.Infrastructure;

namespace SmsGateway.Api;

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
