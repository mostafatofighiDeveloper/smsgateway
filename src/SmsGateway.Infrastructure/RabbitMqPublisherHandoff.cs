using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace SmsGateway.Infrastructure;

/// <summary>Operator control for single-node RabbitMQ with internal users dedicated to a TX02 stream.</summary>
public sealed class RabbitMqPublisherHandoff(HttpClient management)
{
    private const string Denied = "(?!)";
    private static readonly TimeSpan VerificationTimeout = TimeSpan.FromSeconds(20);

    public static string OwnerUser(Guid scope, long generation)
    {
        ArgumentOutOfRangeException.ThrowIfEqual(scope, Guid.Empty);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(generation);
        return FormattableString.Invariant($"tx02-owner-{scope:N}-{generation}");
    }

    /// <summary>
    /// The caller holds the transfer authority and pre-provisions exactly one successor, without permissions.
    /// Owner user names are permanent generation identifiers and must never be recreated after revocation.
    /// </summary>
    public async Task<string> FenceAndAuthorizeAsync(Guid scope, long currentGeneration, string virtualHost,
        string stream, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(virtualHost);
        ArgumentException.ThrowIfNullOrWhiteSpace(stream);
        var oldUser = OwnerUser(scope, currentGeneration);
        var newUser = OwnerUser(scope, checked(currentGeneration + 1));
        var streamPattern = StreamPattern(stream);
        var broker = await ReadSingleRunningNodeAsync(cancellationToken);

        await RequireUntaggedUserAsync(oldUser, cancellationToken);
        await RequireUntaggedUserAsync(newUser, cancellationToken);
        if (!await HasOnlyStreamPermissionAsync(oldUser, virtualHost, streamPattern, cancellationToken))
            throw new InvalidOperationException("The original account must be dedicated to this stream.");

        var newPermissions = await ReadAsync($"api/users/{newUser}/permissions", cancellationToken);
        if (newPermissions.GetArrayLength() != 0)
            throw new InvalidOperationException("The replacement account already has broker permissions.");

        using var verification = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        verification.CancelAfter(VerificationTimeout);
        var token = verification.Token;
        // Establish that monitoring can see this user's live Stream connection before using its absence as evidence.
        await WaitForConnectionsAsync(virtualHost, oldUser, expected: true, token);

        using var delete = await management.DeleteAsync($"api/users/{oldUser}", token);
        delete.EnsureSuccessStatusCode();
        if (!await UserIsAbsentAsync(oldUser, token))
            throw new InvalidOperationException("RabbitMQ did not verify removal of the original account.");

        await WaitForConnectionsAsync(virtualHost, oldUser, expected: false, token);
        if (await ReadSingleRunningNodeAsync(token) != broker)
            throw new InvalidOperationException("The RabbitMQ node changed during ownership transfer.");

        using var grant = await management.PutAsJsonAsync($"api/permissions/{Uri.EscapeDataString(virtualHost)}/{newUser}",
            new { configure = Denied, write = streamPattern, read = streamPattern }, token);
        grant.EnsureSuccessStatusCode();
        return broker;
    }

    internal async Task<string?> VerifyCompletedTransferAsync(Guid scope, long priorGeneration, string virtualHost,
        string stream, CancellationToken token)
    {
        var oldUser = OwnerUser(scope, priorGeneration);
        var newUser = OwnerUser(scope, checked(priorGeneration + 1));
        var node = await ReadSingleRunningNodeAsync(token);
        if (!await UserIsAbsentAsync(oldUser, token) || await HasStreamConnectionAsync(virtualHost, oldUser, token))
            return null;

        await RequireUntaggedUserAsync(newUser, token);
        if (!await HasOnlyStreamPermissionAsync(newUser, virtualHost, StreamPattern(stream), token))
            return null;
        if (await ReadSingleRunningNodeAsync(token) != node)
            throw new InvalidOperationException("The RabbitMQ node changed during ownership reconciliation.");
        return node;
    }

    public static string StreamPattern(string stream) => $"\\A{Regex.Escape(stream)}\\z";

    private async Task<string> ReadSingleRunningNodeAsync(CancellationToken token)
    {
        var nodes = await ReadAsync("api/nodes", token);
        if (nodes.GetArrayLength() != 1 || !nodes[0].GetProperty("running").GetBoolean())
            throw new InvalidOperationException("An ownership transfer requires the verified single-node RabbitMQ topology.");
        return nodes[0].GetProperty("name").GetString()
            ?? throw new InvalidOperationException("RabbitMQ returned no node identity.");
    }

    private async Task RequireUntaggedUserAsync(string user, CancellationToken token)
    {
        var account = await ReadAsync($"api/users/{user}", token);
        if (account.GetProperty("tags").GetArrayLength() != 0)
            throw new InvalidOperationException("TX02 publisher accounts must have no RabbitMQ management tags.");
    }

    private async Task WaitForConnectionsAsync(string virtualHost, string user, bool expected, CancellationToken token)
    {
        do
        {
            if (await HasStreamConnectionAsync(virtualHost, user, token) == expected)
                return;
            await Task.Delay(TimeSpan.FromMilliseconds(250), token);
        } while (true);
    }

    private async Task<bool> HasStreamConnectionAsync(string virtualHost, string user, CancellationToken token)
    {
        var connections = await ReadAsync($"api/stream/connections/{Uri.EscapeDataString(virtualHost)}", token);
        return connections.EnumerateArray().Any(connection => connection.GetProperty("user").GetString() == user);
    }

    private async Task<bool> UserIsAbsentAsync(string user, CancellationToken token)
    {
        using var response = await management.GetAsync($"api/users/{user}", token);
        if (response.StatusCode == HttpStatusCode.NotFound)
            return true;
        response.EnsureSuccessStatusCode();
        return false;
    }

    private async Task<bool> HasOnlyStreamPermissionAsync(string user, string virtualHost, string pattern,
        CancellationToken token)
    {
        var permissions = await ReadAsync($"api/users/{user}/permissions", token);
        return permissions.GetArrayLength() == 1
            && permissions[0].GetProperty("vhost").GetString() == virtualHost
            && permissions[0].GetProperty("configure").GetString() == Denied
            && permissions[0].GetProperty("read").GetString() == pattern
            && permissions[0].GetProperty("write").GetString() == pattern;
    }

    private async Task<JsonElement> ReadAsync(string path, CancellationToken token)
    {
        using var response = await management.GetAsync(path, token);
        response.EnsureSuccessStatusCode();
        return await response.Content.ReadFromJsonAsync<JsonElement>(token);
    }
}
