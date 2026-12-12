using System.Net;
using RabbitMQ.Stream.Client;
using SmsGateway.Application;
using SmsGateway.Infrastructure;

namespace SmsGateway.Api;

public static class Tx02Hosting
{
    public static IServiceCollection AddTx02Relay(this IServiceCollection services, IConfiguration configuration)
    {
        var settings = configuration.GetSection("Tx02");
        if (!settings.GetValue<bool>("Enabled"))
            return services;

        var producer = Required(settings, "ProducerName");
        if (producer.Length > 128 || producer != producer.Trim())
            throw new InvalidOperationException("Invalid TX02 producer name.");
        var host = Required(settings, "Host");
        var port = settings.GetValue("Port", 5552);
        var connection = configuration.GetConnectionString("SmsGateway")
            ?? throw new InvalidOperationException("The TX02 SQL connection is required.");
        var broker = new StreamSystemConfig
        {
            Endpoints = [new DnsEndPoint(host, port)],
            UserName = Required(settings, "User"),
            Password = Required(settings, "Password"),
            VirtualHost = Required(settings, "VirtualHost")
        };
        if (settings.GetValue<bool>("UseLoopbackAddressResolver"))
        {
            if (!IPAddress.TryParse(host, out var address) || !IPAddress.IsLoopback(address))
                throw new InvalidOperationException("The loopback resolver requires a numeric loopback broker address.");
            broker = broker with { AddressResolver = new AddressResolver(new IPEndPoint(address, port)) };
        }
        var store = new SqlPublicationStore(connection);
        var journal = new RabbitConfirmedJournal(producer, broker, new SqlPublishingIdStore(connection),
            new SqlStreamPublisherAuthorityStore(connection), new SqlStreamRelayBudget(connection));
        services.AddSingleton(new OutboxPump(new SqlPendingOutbox(connection, producer), new PublishOutboxEvent(store, journal)));
        services.AddHostedService<Tx02RelayWorker>();
        return services;
    }

    private static string Required(IConfiguration section, string key) =>
        string.IsNullOrWhiteSpace(section[key])
            ? throw new InvalidOperationException($"TX02 configuration {key} is required when the relay is enabled.")
            : section[key]!;
}

internal sealed class Tx02RelayWorker(OutboxPump pump, ILogger<Tx02RelayWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    if (await pump.RunOnceAsync(1, stoppingToken) != 0)
                        continue;
                }
                catch (StreamByteCapacityException) { }
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { }
        catch (StreamRelayCapacityException)
        {
            logger.LogWarning("TX02 stopped because journal capacity was exhausted. Reconcile or rotate the stream before restarting.");
        }
        catch (Exception error)
        {
            logger.LogError("TX02 stopped after an unverified publication outcome ({FailureType}).", error.GetType().Name);
        }
    }
}
