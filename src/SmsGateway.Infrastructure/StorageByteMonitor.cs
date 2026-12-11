using System.Data;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using RabbitMQ.Stream.Client;

namespace SmsGateway.Infrastructure;

public sealed record StorageByteBudgetSettings(string Producer, Guid Incarnation, string StreamDataRoot,
    long LimitBytes, long MinDiskFreeBytes, int SlotBytes, int MaxAgeSeconds);

/// <summary>Samples the local, single-node Stream files for an explicitly enrolled TX14 destination.</summary>
public sealed class StorageByteMonitor(string connectionString, StorageByteBudgetSettings settings, StreamSystemConfig config,
    HttpClient? management = null)
{
    public Task RefreshAsync(CancellationToken token) => RefreshAsync(null, token);

    internal async Task RefreshAsync(Func<long, long>? limitObservedFree, CancellationToken token)
    {
        if (!Path.IsPathFullyQualified(settings.StreamDataRoot) || settings.Incarnation == Guid.Empty
            || settings.LimitBytes is < 1 or > 1_000_000_000_000
            || settings.MinDiskFreeBytes is < 0 or > 1_000_000_000_000_000
            || settings.SlotBytes is < 4096 or > 1_048_576 || settings.MaxAgeSeconds is < 2 or > 300
            || config.Endpoints.Count != 1 || config.Endpoints.Single() is not IPEndPoint endpoint || !IPAddress.IsLoopback(endpoint.Address))
            throw new InvalidOperationException("TX14 byte monitoring requires bounded settings and a local broker endpoint.");
        await using var producerLock = await new SqlPublishingIdStore(connectionString).AcquireProducerAsync(settings.Producer, token);
        var authority = await new SqlStreamPublisherAuthorityStore(connectionString).ReadActiveStreamAsync(settings.Producer, token);
        if (authority?.CutoverBarrierOffset is null || authority.Incarnation != settings.Incarnation
            || config.VirtualHost != authority.VirtualHost
            || config.UserName != RabbitMqPublisherHandoff.OwnerUser(authority.ScopeId, authority.Generation)
            || authority.Stream.Length == 0
            || authority.Stream.Any(character => !char.IsAsciiLetterOrDigit(character) && character is not ('.' or '-' or '_')))
            throw new InvalidOperationException("The selected TX14 byte monitor is outside the current destination authority.");
        await using var db = new SqlConnection(connectionString);
        await db.OpenAsync(token);
        await using var register = new SqlCommand("""
            IF NOT EXISTS (SELECT 1 FROM integration.StorageCutoverPublisherGrants
                WHERE DestinationIncarnation = @incarnation AND PublishingEnabledAt IS NOT NULL)
                THROW 51068, 'The TX14 byte budget requires a completed cutover', 1;
            IF NOT EXISTS (SELECT 1 FROM integration.StreamByteBudgets WHERE Incarnation = @incarnation)
                INSERT integration.StreamByteBudgets (Incarnation, LimitBytes, MinDiskFreeBytes, SlotBytes, MaxAgeSeconds)
                VALUES (@incarnation, @limit, @diskFloor, @slot, @age);
            IF NOT EXISTS (SELECT 1 FROM integration.StreamByteBudgets WHERE Incarnation = @incarnation
                AND LimitBytes = @limit AND MinDiskFreeBytes = @diskFloor AND SlotBytes = @slot AND MaxAgeSeconds = @age)
                THROW 51068, 'The enrolled TX14 byte policy differs from the monitor configuration', 1;
            SELECT SYSUTCDATETIME();
            """, db);
        register.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = authority.Incarnation;
        register.Parameters.Add("@limit", SqlDbType.BigInt).Value = settings.LimitBytes;
        register.Parameters.Add("@diskFloor", SqlDbType.BigInt).Value = settings.MinDiskFreeBytes;
        register.Parameters.Add("@slot", SqlDbType.Int).Value = settings.SlotBytes;
        register.Parameters.Add("@age", SqlDbType.Int).Value = settings.MaxAgeSeconds;
        var started = (DateTime)(await register.ExecuteScalarAsync(token))!;
        await using var invalidate = new SqlCommand(
            "UPDATE integration.StreamByteBudgets SET ObservedAt = NULL WHERE Incarnation = @incarnation;", db);
        invalidate.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = authority.Incarnation;
        await invalidate.ExecuteNonQueryAsync(token);
        using var fallback = management is null ? new HttpClient { BaseAddress = new Uri("http://127.0.0.1:15672/") } : null;
        var client = management ?? fallback!;
        if (management is null)
            client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic",
                Convert.ToBase64String(Encoding.UTF8.GetBytes($"{config.UserName}:{config.Password}")));
        using var response = await client.GetAsync(
            $"api/queues/{Uri.EscapeDataString(authority.VirtualHost)}/{Uri.EscapeDataString(authority.Stream)}", token);
        response.EnsureSuccessStatusCode();
        var queue = await response.Content.ReadFromJsonAsync<JsonElement>(token);
        var arguments = queue.GetProperty("arguments");
        var policy = queue.GetProperty("effective_policy_definition");
        if (queue.GetProperty("type").GetString() != "stream"
            || Effective("max-age", "x-max-age") is not null
            || Effective("max-length-bytes", "x-max-length-bytes") is not JsonElement limit
            || !limit.TryGetInt64(out var retained) || retained < settings.LimitBytes)
            throw new InvalidOperationException("The effective RabbitMQ retention cannot preserve the enrolled TX14 byte policy.");

        JsonElement? Effective(string name, string argument) =>
            policy.ValueKind == JsonValueKind.Object && policy.TryGetProperty(name, out var overridden) ? overridden
            : arguments.TryGetProperty(argument, out var declared) ? declared : null;

        var broker = await StreamSystem.Create(config);
        try
        {
            await new StreamEventPositionReader(broker).VerifyIncarnationAsync(authority.Stream, authority.Incarnation, token);
        }
        finally { await broker.Close(); }
        var directory = Directory.EnumerateDirectories(settings.StreamDataRoot, $"*{authority.Stream}*", SearchOption.AllDirectories)
            .Single();
        var segments = Directory.GetFiles(directory, "*.segment");
        var indexes = Directory.GetFiles(directory, "*.index");
        if (segments.Length == 0 || !segments.Any(file => Path.GetFileNameWithoutExtension(file).All(character => character == '0'))
            || !segments.Select(Path.GetFileNameWithoutExtension).Order().SequenceEqual(indexes.Select(Path.GetFileNameWithoutExtension).Order()))
            throw new InvalidDataException("The local TX14 Stream files are missing, incomplete or no longer retain offset zero.");
        var used = segments.Concat(indexes).Sum(path => new FileInfo(path).Length);
        var free = new DriveInfo(Path.GetPathRoot(directory)!).AvailableFreeSpace;
        if (limitObservedFree is not null)
            free = Math.Min(free, limitObservedFree(free));

        await using var update = new SqlCommand("""
            UPDATE budget SET ObservedBytes = @used, ObservedFreeBytes = @free, ObservedAt = @started,
                SampleGeneration = @generation, ReservedBytes = GREATEST(ReservedBytes, @used)
            FROM integration.StreamByteBudgets budget
            JOIN integration.StreamIncarnations stream WITH (HOLDLOCK) ON stream.Incarnation = budget.Incarnation
            JOIN integration.StreamPublisherAuthorities owner WITH (HOLDLOCK) ON owner.ProducerName = stream.ProducerName
            WHERE budget.Incarnation = @incarnation AND owner.ProducerName = @producer AND owner.Generation = @generation
                AND NOT EXISTS (SELECT 1 FROM integration.StreamPublisherHandoffs WITH (HOLDLOCK)
                    WHERE ProducerName = @producer AND CompletedAt IS NULL);
            """, db);
        update.Parameters.Add("@incarnation", SqlDbType.UniqueIdentifier).Value = authority.Incarnation;
        update.Parameters.Add("@producer", SqlDbType.NVarChar, 128).Value = settings.Producer;
        update.Parameters.Add("@generation", SqlDbType.BigInt).Value = authority.Generation;
        update.Parameters.Add("@used", SqlDbType.BigInt).Value = used;
        update.Parameters.Add("@free", SqlDbType.BigInt).Value = free;
        update.Parameters.Add("@started", SqlDbType.DateTime2).Value = started;
        if (await update.ExecuteNonQueryAsync(token) != 1)
            throw new InvalidOperationException("The destination changed during TX14 byte monitoring.");
    }
}
