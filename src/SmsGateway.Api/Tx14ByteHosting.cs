using System.Net;
using System.Net.Http.Headers;
using System.Text;
using RabbitMQ.Stream.Client;
using SmsGateway.Infrastructure;

namespace SmsGateway.Api;

public static class Tx14ByteHosting
{
    public static IServiceCollection AddTx14ByteMonitor(this IServiceCollection services, IConfiguration configuration)
    {
        var settings = configuration.GetSection("Tx14Bytes");
        if (!settings.GetValue<bool>("Enabled"))
            return services;

        string Required(string key) => settings[key] is { } value && !string.IsNullOrWhiteSpace(value)
            ? value : throw new InvalidOperationException($"TX14Bytes configuration {key} is required.");

        var intervalSeconds = settings.GetValue("IntervalSeconds", 2);
        var maxAge = settings.GetValue("MaxAgeSeconds", 15);
        if (intervalSeconds < 1 || maxAge is < 2 or > 300 || intervalSeconds >= maxAge)
            throw new InvalidOperationException("The TX14 byte monitor interval must be shorter than its observation lifetime.");
        var connection = configuration.GetConnectionString("SmsGateway")
            ?? throw new InvalidOperationException("The TX14 SQL connection is required.");
        var policy = new StorageByteBudgetSettings(Required("ProducerName"), settings.GetValue<Guid>("Incarnation"),
            Required("StreamDataRoot"), settings.GetValue<long>("LimitBytes"),
            settings.GetValue("MinDiskFreeBytes", 2_147_483_648L), settings.GetValue("SlotBytes", 262_144), maxAge);
        var broker = new StreamSystemConfig
        {
            Endpoints = [new IPEndPoint(IPAddress.Loopback, settings.GetValue("Port", 5552))],
            VirtualHost = Required("VirtualHost"), UserName = Required("User"), Password = Required("Password")
        };
        services.AddHttpClient("Tx14Retention", client =>
        {
            client.BaseAddress = new Uri("http://127.0.0.1:15672/");
            client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic",
                Convert.ToBase64String(Encoding.UTF8.GetBytes($"{Required("ManagementUser")}:{Required("ManagementPassword")}")));
        });
        services.AddHostedService(provider => new Tx14ByteMonitorWorker(new StorageByteMonitor(connection, policy, broker,
            provider.GetRequiredService<IHttpClientFactory>().CreateClient("Tx14Retention")),
            TimeSpan.FromSeconds(intervalSeconds), provider.GetRequiredService<ILogger<Tx14ByteMonitorWorker>>()));
        return services;
    }
}

internal sealed class Tx14ByteMonitorWorker(StorageByteMonitor monitor, TimeSpan interval, ILogger<Tx14ByteMonitorWorker> logger)
    : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try { await monitor.RefreshAsync(stoppingToken); }
                catch (Exception error) when (!stoppingToken.IsCancellationRequested)
                {
                    logger.LogWarning("TX14 byte observation unavailable ({FailureType}).", error.GetType().Name);
                }
                await Task.Delay(interval, stoppingToken);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { }
    }
}
