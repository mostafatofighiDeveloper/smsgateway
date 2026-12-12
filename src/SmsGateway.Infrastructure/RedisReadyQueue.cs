using StackExchange.Redis;

namespace SmsGateway.Infrastructure;

public sealed class RedisReadyQueue : IDisposable
{
    private readonly ConnectionMultiplexer connection;
    private readonly RedisKey ready;
    private readonly RedisKey window;
    private readonly int tps;

    public RedisReadyQueue(string endpoint, long customer, Guid owner, long epoch, long provider, int tps)
    {
        if (tps is < 1 or > 100000) throw new ArgumentOutOfRangeException(nameof(tps));
        var config = ConfigurationOptions.Parse(endpoint);
        config.AbortOnConnectFail = false;
        config.BacklogPolicy = BacklogPolicy.FailFast;
        config.ConnectRetry = 1;
        config.ConnectTimeout = 1500;
        config.AsyncTimeout = 1500;
        connection = ConnectionMultiplexer.Connect(config);
        var prefix = $"sms:dispatch:{{{provider}}}";
        ready = $"{prefix}:ready:{customer}:{owner:N}:{epoch}";
        window = $"{prefix}:permits";
        this.tps = tps;
    }

    // Replace the bounded SQL projection atomically, retaining exact bigint IDs as strings.
    public async Task RebuildAsync(IReadOnlyList<long> due, CancellationToken token)
    {
        const string rebuild = """
            redis.call('DEL', KEYS[1])
            if #ARGV > 0 then
                redis.call('RPUSH', KEYS[1], unpack(ARGV))
                redis.call('EXPIRE', KEYS[1], 120)
            end
            return #ARGV
            """;
        await connection.GetDatabase().ScriptEvaluateAsync(rebuild, [ready],
            due.Select(id => (RedisValue)id).ToArray()).WaitAsync(token);
    }

    public async Task<long?> TakeAsync(CancellationToken token)
    {
        // A missing rate history requires one quiet second, including after Redis data loss.
        // Keep a sentinel so a normally drained window is distinct from a lost one.
        const string take = """
            if redis.call('LLEN', KEYS[1]) == 0 then return false end
            local stamp = redis.call('TIME')
            local now = stamp[1] * 1000000 + stamp[2]
            local start = redis.call('ZSCORE', KEYS[2], 'start')
            if not start then
                redis.call('ZADD', KEYS[2], now, 'start')
                redis.call('EXPIRE', KEYS[2], 180)
                return false
            end
            if now - tonumber(start) < 1000000 then return false end
            redis.call('ZREMRANGEBYSCORE', KEYS[2], '(' .. start, now - 1000000)
            if redis.call('ZCARD', KEYS[2]) > tonumber(ARGV[1]) then return false end
            redis.call('ZADD', KEYS[2], now, ARGV[2])
            redis.call('EXPIRE', KEYS[2], 180)
            return redis.call('LPOP', KEYS[1])
            """;
        var result = await connection.GetDatabase().ScriptEvaluateAsync(take, [ready, window],
            [tps, Guid.NewGuid().ToString("N")]).WaitAsync(token);
        return result.IsNull ? null : (long)result;
    }

    public void Dispose() => connection.Dispose();
}
