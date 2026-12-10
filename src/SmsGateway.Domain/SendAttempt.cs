namespace SmsGateway.Domain;

public enum AttemptState { IntentRecorded, Accepted, DefinitiveRejected, FailedBeforeSubmit, Ambiguous }

/// <summary>Pure transition rules. Persistence and fencing must be enforced by the application transaction.</summary>
public sealed class SendAttempt
{
    private readonly Dictionary<Guid, (AttemptState State, string? ProviderId)> results = [];
    public Guid Id { get; }
    public long PartId { get; }
    public long ProviderAccountId { get; }
    public long Epoch { get; }
    public AttemptState State { get; private set; } = AttemptState.IntentRecorded;
    public string? ProviderMessageId { get; private set; }
    // Eligibility is not permission: routing, reservation and fencing still need validation.
    public bool CanConsiderAnotherAttempt => State is AttemptState.DefinitiveRejected or AttemptState.FailedBeforeSubmit;

    public SendAttempt(Guid id, long partId, long providerAccountId, long epoch)
    {
        if (id == Guid.Empty) throw new ArgumentException("Stable attempt identity required.", nameof(id));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(partId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(providerAccountId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(epoch);
        (Id, PartId, ProviderAccountId, Epoch) = (id, partId, providerAccountId, epoch);
    }

    public bool RecordResult(Guid eventId, AttemptState outcome, string? providerMessageId = null)
    {
        if (eventId == Guid.Empty) throw new ArgumentException("Stable result identity required.", nameof(eventId));
        if (!Enum.IsDefined(outcome) || outcome == AttemptState.IntentRecorded)
            throw new ArgumentOutOfRangeException(nameof(outcome));
        if (outcome != AttemptState.Accepted && providerMessageId is not null)
            throw new ArgumentException("Only acceptance can carry a provider message ID.");
        if (providerMessageId is not null && string.IsNullOrWhiteSpace(providerMessageId))
            throw new ArgumentException("Provider ID must be absent or nonblank.");
        if (results.TryGetValue(eventId, out var previous))
        {
            if (previous != (outcome, providerMessageId)) throw new InvalidOperationException("Conflicting replay.");
            return false;
        }
        if (State != AttemptState.IntentRecorded)
            throw new InvalidOperationException("Resolution requires a separate evidence-reviewed workflow.");
        results.Add(eventId, (outcome, providerMessageId));
        State = outcome;
        ProviderMessageId = providerMessageId; // Preserve exact provider case and formatting.
        return true;
    }
}
