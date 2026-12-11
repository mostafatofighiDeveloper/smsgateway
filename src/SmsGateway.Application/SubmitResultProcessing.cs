using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using SmsGateway.Domain;

namespace SmsGateway.Application;

public sealed record SubmitResult(Guid ResultEventId, AttemptState Outcome, string? ProviderMessageId, byte[] Evidence);
public sealed record ProviderSubmitResponse(AttemptState Outcome, string? ProviderMessageId, byte[] Evidence);

public interface ISmsSubmitter
{
    Task<ProviderSubmitResponse> SubmitAsync(SendAttempt attempt, CancellationToken token);
}

public interface ISubmitResultStore
{
    Task<bool> RecordIntentAsync(SendAttempt attempt, int attemptNo, string providerAccount, Guid ownerId, CancellationToken token);
    Task<bool> RecordResultAsync(Guid attemptId, SubmitResult result, CancellationToken token);
    Task<SubmitResult?> FindResultAsync(Guid attemptId, CancellationToken token);
}

/// <summary>Persists TX05 before the provider call and TX06 before exposing acceptance or correlation.</summary>
public sealed class SubmitResultProcessor(ISubmitResultStore store, ISmsSubmitter submitter)
{
    public async Task<SubmitResult> SubmitAsync(SendAttempt attempt, int attemptNo, string providerAccount, Guid ownerId,
        CancellationToken token)
    {
        if (!await store.RecordIntentAsync(attempt, attemptNo, providerAccount, ownerId, token))
        {
            var existing = await store.FindResultAsync(attempt.Id, token);
            return existing ?? throw new InvalidOperationException(
                "A durable send intent already exists without a result; reconcile it instead of resending.");
        }

        ProviderSubmitResponse response;
        try { response = await submitter.SubmitAsync(attempt, token); }
        catch (Exception error)
        {
            response = new ProviderSubmitResponse(AttemptState.Ambiguous, null,
                JsonSerializer.SerializeToUtf8Bytes(new { stage = "provider-submit-unknown", failure = error.GetType().Name }));
        }
        var result = new SubmitResult(StableResultId(attempt.Id), response.Outcome,
            response.ProviderMessageId, response.Evidence);
        await store.RecordResultAsync(attempt.Id, result, CancellationToken.None);
        return result;
    }

    private static Guid StableResultId(Guid attemptId)
    {
        var digest = SHA256.HashData(Encoding.UTF8.GetBytes("sms-gateway:TX06:" + attemptId.ToString("N")));
        return new Guid(digest.AsSpan(0, 16));
    }
}
