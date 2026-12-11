using System.Data;
using Microsoft.Data.SqlClient;
using SmsGateway.Application;
using SmsGateway.Domain;
using SmsGateway.Infrastructure;

internal static class DispatchGuardScenario
{
    public static async Task<Guid> RunAsync(SqlConnection sql, SqlSubmitResultStore store, long customer,
        long submission, long[] parts, Guid oldOwner, string provider, Guid admissionEvent, CancellationToken token)
    {
        var oldAttempt = new SendAttempt(Guid.NewGuid(), parts[4], 1, 1);
        var simulator = new TimeoutSubmitter();
        var submit = new SubmitResultProcessor(store, simulator);
        await RejectAsync(51082, () => store.ClaimAsync(oldAttempt, 1, provider, oldOwner, token));
        await RejectAsync(51082, () => submit.SubmitAsync(oldAttempt, 1, provider, oldOwner, token));

        await using var fixture = new SqlCommand("""
            INSERT messaging.AdmissionReservations (SubmissionId, Currency, UnitPriceMinor, TotalMinor, PolicyVersionId)
                VALUES (@submission, 'IRR', 1, 6, 1);
            """, sql);
        fixture.Parameters.Add("@submission", SqlDbType.BigInt).Value = submission;
        fixture.Parameters.Add("@event", SqlDbType.UniqueIdentifier).Value = admissionEvent;
        await fixture.ExecuteNonQueryAsync(token);
        await RejectAsync(51083, () => store.ClaimAsync(oldAttempt, 1, provider, oldOwner, token));

        fixture.CommandText = """
            DECLARE @now datetime2(3) = SYSUTCDATETIME();
            INSERT integration.OutboxEvents (EventId, SubmissionId, EventType, SchemaVersion, Payload, CreatedAt, PublishedAt)
                VALUES (@event, @submission, 'AdmissionRecorded', 1, 0x7B7D, @now, @now);
            INSERT integration.PublicationConfirmations (EventId, StreamIncarnation, StreamPartition, StreamOffset, ConfirmedAt)
                VALUES (@event, NEWID(), 'dispatch-guard-fixture', 0, @now);
            """;
        await fixture.ExecuteNonQueryAsync(token);
        await RejectAsync(51085, () => submit.SubmitAsync(oldAttempt, 1, provider, oldOwner, token));
        await store.ClaimAsync(oldAttempt, 1, provider, oldOwner, token);
        var competing = new SendAttempt(Guid.NewGuid(), parts[4], 1, 1);
        await RejectAsync(51085, () => store.ClaimAsync(competing, 1, provider, oldOwner, token));

        var newOwner = Guid.NewGuid();
        await using var transfer = new SqlCommand("messaging.TransferDispatchOwner", sql)
        {
            CommandType = CommandType.StoredProcedure
        };
        transfer.Parameters.Add("@Customer", SqlDbType.BigInt).Value = customer;
        transfer.Parameters.Add("@OldOwner", SqlDbType.UniqueIdentifier).Value = oldOwner;
        transfer.Parameters.Add("@Epoch", SqlDbType.BigInt).Value = 1L;
        transfer.Parameters.Add("@NewOwner", SqlDbType.UniqueIdentifier).Value = newOwner;
        await transfer.ExecuteNonQueryAsync(token);
        await RejectAsync(51081, () => submit.SubmitAsync(oldAttempt, 1, provider, oldOwner, token));
        if (simulator.Calls != 0) throw new InvalidOperationException("Rejected dispatch reached the provider.");

        var current = new SendAttempt(Guid.NewGuid(), parts[4], 1, 2);
        await store.ClaimAsync(current, 1, provider, newOwner, token);
        var first = await submit.SubmitAsync(current, 1, provider, newOwner, token);
        var replay = await submit.SubmitAsync(current, 1, provider, newOwner, token);
        if (first.Outcome != AttemptState.Ambiguous || replay.Outcome != first.Outcome
            || replay.ResultEventId != first.ResultEventId || simulator.Calls != 1)
            throw new InvalidOperationException("Ambiguous dispatch was not replayed safely.");
        await RejectAsync(51084, () => store.ClaimAsync(new SendAttempt(Guid.NewGuid(), parts[4], 1, 2),
            2, provider, newOwner, token));

        fixture.CommandText = """
            SELECT COUNT(*) FROM messaging.SendAttempts a
            JOIN messaging.SubmitResults r ON a.AttemptId = r.AttemptId
            WHERE a.PartId = @part AND a.State = 'Ambiguous' AND r.Outcome = 'Ambiguous'
              AND NOT EXISTS (SELECT 1 FROM integration.ProviderAttemptCorrelations c WHERE c.AttemptId = a.AttemptId);
            """;
        fixture.Parameters.Add("@part", SqlDbType.BigInt).Value = parts[4];
        if (await fixture.ExecuteScalarAsync(token) is not 1)
            throw new InvalidOperationException("SQL lost the ambiguous result or generated a correlation.");

        var expired = new SendAttempt(Guid.NewGuid(), parts[5], 1, 2);
        await store.ClaimAsync(expired, 1, provider, newOwner, token);
        fixture.CommandText = "UPDATE messaging.DispatchClaims SET ExpiresAt = DATEADD(second, -1, SYSUTCDATETIME()) WHERE AttemptId = @expired;";
        fixture.Parameters.Add("@expired", SqlDbType.UniqueIdentifier).Value = expired.Id;
        await fixture.ExecuteNonQueryAsync(token);
        await RejectAsync(51085, () => submit.SubmitAsync(expired, 1, provider, newOwner, token));
        var inFlight = new SendAttempt(Guid.NewGuid(), parts[5], 1, 2);
        await store.ClaimAsync(inFlight, 1, provider, newOwner, token);
        await store.RecordIntentAsync(inFlight, 1, provider, newOwner, token);
        transfer.Parameters["@OldOwner"].Value = newOwner;
        transfer.Parameters["@Epoch"].Value = 2L;
        transfer.Parameters["@NewOwner"].Value = Guid.NewGuid();
        await RejectAsync(51084, () => transfer.ExecuteNonQueryAsync(token));
        try
        {
            await submit.SubmitAsync(inFlight, 1, provider, newOwner, token);
            throw new Exception("Unresolved intent was retried.");
        }
        catch (InvalidOperationException error) when (error.Message.Contains("reconcile it", StringComparison.Ordinal)) { }
        if (simulator.Calls != 1) throw new InvalidOperationException("Unresolved intent reached the provider.");
        Console.WriteLine("TX04_TX05_RESERVATION_CLAIM_EPOCH_AND_AMBIGUOUS_REPLAY_VERIFIED");
        return newOwner;
    }

    private static async Task RejectAsync(int sqlError, Func<Task> action)
    {
        try { await action(); }
        catch (SqlException error) when (error.Number == sqlError) { return; }
        throw new InvalidOperationException($"Expected SQL rejection {sqlError}.");
    }

    private sealed class TimeoutSubmitter : ISmsSubmitter
    {
        public int Calls { get; private set; }

        public Task<ProviderSubmitResponse> SubmitAsync(SendAttempt attempt, CancellationToken token)
        {
            Calls++;
            throw new TimeoutException("Simulated provider response was lost.");
        }
    }
}
