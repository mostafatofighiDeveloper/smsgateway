using System.Net;
using RabbitMQ.Stream.Client;
using SmsGateway.Infrastructure;

namespace SmsGateway.Api;

public static class Tx14Hosting
{
    public static IServiceCollection AddTx14Materializer(this IServiceCollection services, IConfiguration configuration)
    {
        var settings = configuration.GetSection("Tx14");
        if (!settings.GetValue<bool>("Enabled"))
            return services;

        string Required(string key) => settings[key] is { } value && !string.IsNullOrWhiteSpace(value)
            ? value
            : throw new InvalidOperationException($"TX14 configuration {key} is required.");

        var source = Required("SourceProducer");
        var destination = Required("DestinationProducer");
        var incarnation = settings.GetValue<Guid>("DestinationIncarnation");
        var sourceGeneration = settings.GetValue<long>("SourcePreviousGeneration");
        var destinationGeneration = settings.GetValue<long>("DestinationGeneration");
        var ceiling = settings.GetValue<long>("ConfirmedOffset");
        if (source == destination || source != source.Trim() || destination != destination.Trim()
            || source.Length > 128 || destination.Length > 128 || incarnation == Guid.Empty
            || sourceGeneration < 1 || destinationGeneration < 1 || ceiling < 1)
            throw new InvalidOperationException("TX14 requires a valid transfer scope and confirmed offset.");

        var connection = configuration.GetConnectionString("SmsGateway")
            ?? throw new InvalidOperationException("The TX14 SQL connection is required.");
        var host = Required("Host");
        var port = settings.GetValue("Port", 5552);
        EndPoint endpoint = IPAddress.TryParse(host, out var address)
            ? new IPEndPoint(address, port)
            : new DnsEndPoint(host, port);
        var broker = new StreamSystemConfig
        {
            Endpoints = [endpoint],
            VirtualHost = Required("VirtualHost"),
            UserName = Required("User"),
            Password = Required("Password")
        };
        var scope = new StorageMaterializationScope(source, sourceGeneration, destination,
            incarnation, destinationGeneration, ceiling);
        services.AddHostedService(provider => new Tx14MaterializerWorker(new StorageJournalMaterializer(connection),
            scope, broker, provider.GetRequiredService<ILogger<Tx14MaterializerWorker>>()));
        return services;
    }
}

internal sealed class Tx14MaterializerWorker(StorageJournalMaterializer materializer, StorageMaterializationScope scope,
    StreamSystemConfig broker, ILogger<Tx14MaterializerWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                if (await materializer.MaterializeTransferBatchAsync(scope, broker, stoppingToken) == scope.ConfirmedOffset)
                {
                    logger.LogInformation("TX14 reached the confirmed offset and stopped.");
                    return;
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { }
        catch (Exception error)
        {
            logger.LogError("TX14 stopped because transfer progress could not be verified ({FailureType}).", error.GetType().Name);
        }
    }
}
