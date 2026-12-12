using StackExchange.Redis;

namespace SmsGateway.Api;

internal sealed class TestLabRedisProbe(IConfiguration configuration) : IAsyncDisposable
{
    private readonly SemaphoreSlim gate = new(1, 1);
    private ConnectionMultiplexer? connection;
    private string? configuredEndpoint;

    internal async Task<string> StatusAsync(CancellationToken token)
    {
        var endpoint = configuration["TestLab:Redis"] ?? configuration["DispatchScheduling:Redis"];
        if (string.IsNullOrWhiteSpace(endpoint)) return "NOT_CONFIGURED";
        try
        {
            await gate.WaitAsync(token);
            try
            {
                if (connection is null || !connection.IsConnected || configuredEndpoint != endpoint)
                {
                    if (connection is not null) await connection.DisposeAsync();
                    var options = ConfigurationOptions.Parse(endpoint);
                    options.AbortOnConnectFail = true;
                    options.ConnectTimeout = 1000;
                    options.AsyncTimeout = 1000;
                    connection = await ConnectionMultiplexer.ConnectAsync(options);
                    configuredEndpoint = endpoint;
                }
                return await connection.GetDatabase().PingAsync() < TimeSpan.FromSeconds(1) ? "OK" : "DEGRADED";
            }
            finally { gate.Release(); }
        }
        catch (Exception error) when (!token.IsCancellationRequested && error is RedisException or ArgumentException or TimeoutException)
        {
            return "UNAVAILABLE";
        }
    }

    public async ValueTask DisposeAsync()
    {
        await gate.WaitAsync();
        try { if (connection is not null) await connection.DisposeAsync(); }
        finally { gate.Release(); gate.Dispose(); }
    }
}
