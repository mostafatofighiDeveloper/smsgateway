using System.Data;
using Microsoft.Data.SqlClient;
using SmsGateway.Application;
using SmsGateway.Domain;
using SmsGateway.Infrastructure;

internal static class ProviderFailoverScenario
{
    public static async Task RunAsync(string connectionString, SqlConnection sql, long customer, Guid owner,
        string source, List<SendAttempt> attempts, CancellationToken token)
    {
        const string alternate = "failover-simulator";
        var store = new SqlSubmitResultStore(connectionString);
        var decisions = new SqlProviderFailover(connectionString);
        var rejected = new Simulator(AttemptState.DefinitiveRejected);
        var ambiguous = new Simulator(AttemptState.Ambiguous);
        var accepted = new Simulator(AttemptState.Accepted);
        var sendAlternate = new SubmitResultProcessor(store, accepted);
        await using var mutation = new SqlCommand("""
            INSERT messaging.ProviderFailoverRoutes VALUES (@customer, @source, @target, 2, 2, 1);
            """, sql);
        mutation.Parameters.Add("@customer", SqlDbType.BigInt).Value = customer;
        mutation.Parameters.Add("@source", SqlDbType.VarChar, 128).Value = source;
        mutation.Parameters.Add("@target", SqlDbType.VarChar, 128).Value = alternate;
        await mutation.ExecuteNonQueryAsync(token);

        var unknown = await SendPrimaryAsync(attempts[0], ambiguous);
        var unknownTarget = new SendAttempt(Guid.NewGuid(), attempts[0].PartId, 2, 1);
        await RejectAsync(51097, () => decisions.DecideAsync(unknownTarget, 2, alternate, unknown.ResultEventId, owner, token));
        await RejectAsync(51084, () => store.ClaimAsync(unknownTarget, 2, alternate, owner, token));
        await RejectAsync(51084, () => sendAlternate.SubmitAsync(unknownTarget, 2, alternate, owner, token));

        var prior = await SendPrimaryAsync(attempts[1], rejected);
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

        async Task<SubmitResult> SendPrimaryAsync(SendAttempt attempt, Simulator simulator)
        {
            await store.ClaimAsync(attempt, 1, source, owner, token);
            return await new SubmitResultProcessor(store, simulator).SubmitAsync(attempt, 1, source, owner, token);
        }
    }

    private static async Task RejectAsync(int number, Func<Task> action)
    {
        try { await action(); }
        catch (SqlException error) when (error.Number == number) { return; }
        throw new InvalidOperationException($"Expected SQL rejection {number}.");
    }

    private sealed class Simulator(AttemptState outcome) : ISmsSubmitter
    {
        public int Calls { get; private set; }

        public Task<ProviderSubmitResponse> SubmitAsync(SendAttempt attempt, CancellationToken token)
        {
            Calls++;
            if (outcome == AttemptState.Ambiguous) throw new TimeoutException("Simulated response loss.");
            return Task.FromResult(new ProviderSubmitResponse(outcome,
                outcome == AttemptState.Accepted ? attempt.Id.ToString("N") : null, "simulated-result"u8.ToArray()));
        }
    }
}
