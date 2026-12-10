using SmsGateway.Domain;
namespace SmsGateway.Domain.Tests;
public class SendAttemptTests
{
    private static SendAttempt New() => new(Guid.NewGuid(), 1, 2, 1);
    [Theory]
    [InlineData(AttemptState.Accepted, false)]
    [InlineData(AttemptState.Ambiguous, false)]
    [InlineData(AttemptState.DefinitiveRejected, true)]
    [InlineData(AttemptState.FailedBeforeSubmit, true)]
    public void RetryEligibilityRequiresDefinitiveNonAcceptance(AttemptState result, bool eligible)
    {
        var attempt = New();
        Assert.False(attempt.CanConsiderAnotherAttempt);
        attempt.RecordResult(Guid.NewGuid(), result);
        Assert.Equal(eligible, attempt.CanConsiderAnotherAttempt);
    }
    [Fact] public void IdenticalReplayHasNoSecondEffect()
    {
        var attempt = New(); var id = Guid.NewGuid();
        Assert.True(attempt.RecordResult(id, AttemptState.Accepted, "00Ab"));
        Assert.False(attempt.RecordResult(id, AttemptState.Accepted, "00Ab"));
        Assert.Equal("00Ab", attempt.ProviderMessageId);
        Assert.Throws<InvalidOperationException>(() => attempt.RecordResult(id, AttemptState.Accepted, "00ab"));
    }
    [Theory]
    [InlineData(AttemptState.Ambiguous)]
    [InlineData(AttemptState.Accepted)]
    public void LaterFailureCannotAuthorizeResend(AttemptState result)
    {
        var attempt = New(); attempt.RecordResult(Guid.NewGuid(), result);
        Assert.Throws<InvalidOperationException>(() => attempt.RecordResult(Guid.NewGuid(), AttemptState.FailedBeforeSubmit));
        Assert.Equal(result, attempt.State);
        Assert.False(attempt.CanConsiderAnotherAttempt);
    }
    [Fact] public void InvalidOutcomeDoesNotMutateState()
    {
        var attempt = New();
        Assert.Throws<ArgumentOutOfRangeException>(() => attempt.RecordResult(Guid.NewGuid(), (AttemptState)99));
        Assert.Equal(AttemptState.IntentRecorded, attempt.State);
    }
}
