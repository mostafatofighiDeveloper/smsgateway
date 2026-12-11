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

        var destination = Required("DestinationProducer");
        var incarnation = settings.GetValue<Guid>("DestinationIncarnation");
        var destinationGeneration = settings.GetValue<long>("DestinationGeneration");
        var ceiling = settings.GetValue<long>("ConfirmedOffset");
        if (destination != destination.Trim() || destination.Length > 128 || incarnation == Guid.Empty
            || destinationGeneration < 1 || ceiling < 1)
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
        var materializer = new StorageJournalMaterializer(connection);
        Func<CancellationToken, Task<long>> runBatch;
        if (settings.GetValue<bool>("ContinueAfterCutover"))
        {
            var scope = new StorageContinuationScope(destination, incarnation, destinationGeneration, ceiling);
            runBatch = token => materializer.ContinueBatchAsync(scope, broker, token);
        }
        else
        {
            var source = Required("SourceProducer");
            var sourceGeneration = settings.GetValue<long>("SourcePreviousGeneration");
            if (source == destination || source != source.Trim() || source.Length > 128 || sourceGeneration < 1)
                throw new InvalidOperationException("TX14 requires a valid transfer source.");
            var scope = new StorageMaterializationScope(source, sourceGeneration, destination,
                incarnation, destinationGeneration, ceiling);
            runBatch = token => materializer.MaterializeTransferBatchAsync(scope, broker, token);
        }
        services.AddHostedService(provider => new Tx14MaterializerWorker(runBatch,
            ceiling, provider.GetRequiredService<ILogger<Tx14MaterializerWorker>>()));
        return services;
    }
}

internal sealed class Tx14MaterializerWorker(Func<CancellationToken, Task<long>> runBatch, long ceiling,
    ILogger<Tx14MaterializerWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    if (await runBatch(stoppingToken) == ceiling)
                    {
                        logger.LogInformation("TX14 reached the confirmed offset and stopped.");
                        return;
                    }
                }
                catch (StreamByteCapacityException) { await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken); }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { }
        catch (Exception error)
        {
            logger.LogError("TX14 stopped because transfer progress could not be verified ({FailureType}).", error.GetType().Name);
        }
    }
}
