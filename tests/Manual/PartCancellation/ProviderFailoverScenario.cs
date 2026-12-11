using System.Data;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using SmsGateway.Application;
using SmsGateway.Domain;
using SmsGateway.Infrastructure;

internal static class ProviderFailoverScenario
{
    public static async Task RunAsync(string connectionString, SqlConnection sql, long customer, Guid owner,
        string source, List<SendAttempt> attempts, CancellationToken token, bool http = false)
    {
        const string defaultManifest = @"D:\SmsGateway\ProviderSimulator\operator\profiles.json";
        var profiles = http ? JsonSerializer.Deserialize<Profile[]>(await File.ReadAllTextAsync(defaultManifest, token)) : null;
        var primary = profiles?.Single(p => p.Port == 5192);
        var secondary = profiles?.Single(p => p.Port == 5191);
        if (http && (primary is null || secondary is null)) throw new InvalidOperationException("IIS profiles are missing.");
        source = primary?.Name ?? source;
        var alternate = secondary?.Name ?? "failover-simulator";
        if (http)
        {
            using var client = new HttpClient(new HttpClientHandler { AllowAutoRedirect = false, UseProxy = false });
            foreach (var profile in new[] { primary!, secondary! })
            {
                using var response = await client.GetAsync($"http://127.0.0.1:{profile.Port}/stats", token);
                if (!response.IsSuccessStatusCode || !response.Headers.Server.Any(s => s.Product?.Name == "Microsoft-IIS"))
                    throw new InvalidOperationException($"Port {profile.Port} is not served by IIS.");
            }
        }
        var store = new SqlSubmitResultStore(connectionString);
        var decisions = new SqlProviderFailover(connectionString);
        using var rejected = new Simulator(AttemptState.DefinitiveRejected, CreateHttp(primary, 1, SimulatorScenario.Reject));
        using var ambiguous = new Simulator(AttemptState.Ambiguous, CreateHttp(primary, 1, SimulatorScenario.Timeout));
        using var accepted = new Simulator(AttemptState.Accepted, CreateHttp(secondary, 2, SimulatorScenario.Normal));
        var sendAlternate = new SubmitResultProcessor(store, accepted);
        await using var mutation = new SqlCommand("""
            INSERT messaging.ProviderFailoverRoutes VALUES (@customer, @source, @target, 2, 2, 1);
            """, sql);
        mutation.Parameters.Add("@customer", SqlDbType.BigInt).Value = customer;
        mutation.Parameters.Add("@source", SqlDbType.VarChar, 128).Value = source;
        mutation.Parameters.Add("@target", SqlDbType.VarChar, 128).Value = alternate;
        await mutation.ExecuteNonQueryAsync(token);

        var unknown = await SendPrimaryAsync(attempts[0], ambiguous);
        if (unknown.Outcome != AttemptState.Ambiguous || (http && !HasFailure(unknown, "TaskCanceledException")))
            throw new InvalidOperationException("The timeout was not classified as ambiguous.");
        var unknownTarget = new SendAttempt(Guid.NewGuid(), attempts[0].PartId, 2, 1);
        await RejectAsync(51097, () => decisions.DecideAsync(unknownTarget, 2, alternate, unknown.ResultEventId, owner, token));
        await RejectAsync(51084, () => store.ClaimAsync(unknownTarget, 2, alternate, owner, token));
        await RejectAsync(51084, () => sendAlternate.SubmitAsync(unknownTarget, 2, alternate, owner, token));
        if (http)
        {
            using var invalid = new Simulator(AttemptState.Ambiguous, CreateHttp(primary, 1, SimulatorScenario.Malformed));
            var malformed = await SendPrimaryAsync(attempts[2], invalid);
            if (malformed.Outcome != AttemptState.Ambiguous || !HasFailure(malformed, "JsonReaderException"))
                throw new InvalidOperationException("The malformed response was not classified as ambiguous.");
            var malformedTarget = new SendAttempt(Guid.NewGuid(), attempts[2].PartId, 2, 1);
            await RejectAsync(51097, () => decisions.DecideAsync(malformedTarget, 2, alternate, malformed.ResultEventId, owner, token));
            await RejectAsync(51084, () => sendAlternate.SubmitAsync(malformedTarget, 2, alternate, owner, token));
        }

        var prior = await SendPrimaryAsync(attempts[1], rejected);
        if (prior.Outcome != AttemptState.DefinitiveRejected)
            throw new InvalidOperationException("The provider did not return valid rejection evidence.");
        var target = new SendAttempt(Guid.NewGuid(), attempts[1].PartId, 2, 1);
        await RejectAsync(51097, () => store.ClaimAsync(target, 2, alternate, owner, token));
        await RejectAsync(51097, () => decisions.DecideAsync(target, 2, alternate, unknown.ResultEventId, owner, token));
        if (!await decisions.DecideAsync(target, 2, alternate, prior.ResultEventId, owner, token)
            || await decisions.DecideAsync(target, 2, alternate, prior.ResultEventId, owner, token))
            throw new InvalidOperationException("Failover decision replay was not stable.");
        await store.ClaimAsync(target, 2, alternate, owner, token);
        mutation.CommandText = "UPDATE messaging.ProviderFailoverRoutes SET Enabled = 0 WHERE CustomerId = @customer;";
        await mutation.ExecuteNonQueryAsync(token);
        await RejectAsync(51097, () => sendAlternate.SubmitAsync(target, 2, alternate, owner, token));

        mutation.Parameters.Add("@old", SqlDbType.UniqueIdentifier).Value = owner;
        var newOwner = Guid.NewGuid();
        mutation.Parameters.Add("@new", SqlDbType.UniqueIdentifier).Value = newOwner;
        mutation.CommandText = """
            UPDATE messaging.ProviderFailoverRoutes SET Enabled = 1 WHERE CustomerId = @customer;
            EXEC messaging.TransferDispatchOwner @customer, @old, 1, @new;
            """;
        await mutation.ExecuteNonQueryAsync(token);
        await RejectAsync(51081, () => sendAlternate.SubmitAsync(target, 2, alternate, owner, token));
        if (accepted.Calls != 0) throw new InvalidOperationException("A rejected alternate reached the simulator.");

        var current = new SendAttempt(Guid.NewGuid(), target.PartId, 2, 2);
        await decisions.DecideAsync(current, 2, alternate, prior.ResultEventId, newOwner, token);
        await store.ClaimAsync(current, 2, alternate, newOwner, token);
        var sent = await sendAlternate.SubmitAsync(current, 2, alternate, newOwner, token);
        var replay = await sendAlternate.SubmitAsync(current, 2, alternate, newOwner, token);
        if (sent.Outcome != AttemptState.Accepted || replay.ResultEventId != sent.ResultEventId || accepted.Calls != 1)
            throw new InvalidOperationException("Eligible failover or replay was incorrect.");
        Console.WriteLine("TX13_UNKNOWN_BLOCKED_STALE_OWNER_ROUTE_RECHECK_ALTERNATE_ONCE");
        if (http) Console.WriteLine("TX13_IIS_HTTP_422_REJECTION_TIMEOUT_AND_MALFORMED_202_VERIFIED");

        async Task<SubmitResult> SendPrimaryAsync(SendAttempt attempt, Simulator simulator)
        {
            await store.ClaimAsync(attempt, 1, source, owner, token);
            return await new SubmitResultProcessor(store, simulator).SubmitAsync(attempt, 1, source, owner, token);
        }
    }

    private static IisSimulatorSubmitter? CreateHttp(Profile? profile, long id, SimulatorScenario scenario) =>
        profile is null ? null : new(new Uri($"http://127.0.0.1:{profile.Port}/submit"), profile.SubmitToken, id,
            scenario, scenario == SimulatorScenario.Timeout ? TimeSpan.FromSeconds(1) : null);

    private static bool HasFailure(SubmitResult result, string expected)
    {
        using var document = JsonDocument.Parse(result.Evidence);
        return document.RootElement.TryGetProperty("failure", out var failure) && failure.GetString() == expected;
    }

    private sealed record Profile(string Name, int Port, string SubmitToken);

    private static async Task RejectAsync(int number, Func<Task> action)
    {
        try { await action(); }
        catch (SqlException error) when (error.Number == number) { return; }
        throw new InvalidOperationException($"Expected SQL rejection {number}.");
    }

    private sealed class Simulator(AttemptState outcome, IisSimulatorSubmitter? http) : ISmsSubmitter, IDisposable
    {
        public int Calls { get; private set; }

        public Task<ProviderSubmitResponse> SubmitAsync(SendAttempt attempt, CancellationToken token)
        {
            Calls++;
            if (http is not null) return http.SubmitAsync(attempt, token);
            if (outcome == AttemptState.Ambiguous) throw new TimeoutException("Simulated response loss.");
            return Task.FromResult(new ProviderSubmitResponse(outcome,
                outcome == AttemptState.Accepted ? attempt.Id.ToString("N") : null, "simulated-result"u8.ToArray()));
        }

        public void Dispose() => http?.Dispose();
    }
}
