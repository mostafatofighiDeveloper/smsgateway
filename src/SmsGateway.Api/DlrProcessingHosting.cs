using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using Microsoft.Data.SqlClient;
using SmsGateway.Infrastructure;

namespace SmsGateway.Api;

public sealed record DlrProcessingOptions(string ConnectionString, ConnectionFactory Broker, string Queue);

public static class DlrProcessingHosting
{
    public static IServiceCollection AddDlrProcessing(this IServiceCollection services, IConfiguration configuration)
    {
        var section = configuration.GetSection("DlrProcessing");
        if (!section.GetValue<bool>("Enabled")) return services;
        var connectionString = configuration.GetConnectionString("SmsGateway")
            ?? throw new InvalidOperationException("The DLR SQL connection is required when DLR processing is enabled.");
        static string Required(IConfiguration section, string key) =>
            string.IsNullOrWhiteSpace(section[key])
                ? throw new InvalidOperationException($"DlrProcessing:{key} is required when the processor is enabled.")
                : section[key]!;
        var options = new DlrProcessingOptions(connectionString, new ConnectionFactory
        {
            HostName = Required(section, "Host"),
            Port = section.GetValue("Port", 5672),
            VirtualHost = Required(section, "VirtualHost"),
            UserName = Required(section, "User"),
            Password = Required(section, "Password"),
            AutomaticRecoveryEnabled = false
        }, Required(section, "Queue"));
        if (options.Queue.Length > 200 || options.Queue != options.Queue.Trim())
            throw new InvalidOperationException("Invalid DLR queue name.");
        services.AddSingleton(options);
        services.AddHostedService<DlrProcessingWorker>();
        return services;
    }
}

internal sealed class DlrProcessingWorker(DlrProcessingOptions options, ILogger<DlrProcessingWorker> logger)
    : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try { await ConsumeAsync(stoppingToken); }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { return; }
            catch (OperationInterruptedException error) when (error.ShutdownReason?.ReplyCode == 406)
            {
                logger.LogError("DLR queue configuration conflicts with the broker. Correct the queue configuration and restart.");
                throw;
            }
            catch (Exception error) when (error is RabbitMQClientException or SqlException or IOException or TimeoutException
                && error is not InvalidDataException)
            {
                logger.LogWarning("DLR connection will be retried after {FailureType}.", error.GetType().Name);
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
        }
    }

    private async Task ConsumeAsync(CancellationToken stoppingToken)
    {
        await using var connection = await options.Broker.CreateConnectionAsync(stoppingToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: stoppingToken);
        await channel.QueueDeclareAsync(options.Queue, durable: true, exclusive: false, autoDelete: false,
            arguments: new Dictionary<string, object?> { ["x-queue-type"] = "quorum", ["x-delivery-limit"] = -1 },
            cancellationToken: stoppingToken);
        var processor = new SqlDlrProcessor(options.ConnectionString);
        var consumer = new QuorumDlrConsumer(channel, options.Queue, processor);
        logger.LogInformation("DLR worker started with manual acknowledgment for queue {Queue}.", options.Queue);
        Guid? cursor = null;
        var nextReconcile = System.Diagnostics.Stopwatch.StartNew();
        while (!stoppingToken.IsCancellationRequested)
        {
            var processed = await consumer.ProcessOneAsync(stoppingToken);
            if (nextReconcile.Elapsed >= TimeSpan.FromSeconds(2))
            {
                cursor = await processor.ReconcilePendingAsync(cursor, 100, stoppingToken);
                nextReconcile.Restart();
            }
            if (!processed) await Task.Delay(TimeSpan.FromMilliseconds(250), stoppingToken);
        }
    }
}
