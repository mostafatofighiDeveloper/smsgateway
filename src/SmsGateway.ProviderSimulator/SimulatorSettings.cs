internal sealed record SimulatorSettings
{
    public string Name { get; init; } = "";
    public string SubmitTokenSha256 { get; init; } = "";
    public string DlrToken { get; init; } = "";
    public string CallbackUrl { get; init; } = "";
    public int SubmissionsPerSecond { get; init; } = 20;
    public int ResponseDelayMs { get; init; } = 20;
    public int SubmitFailurePercent { get; init; } = 0;
    public int DeliverySuccessPercent { get; init; } = 85;
    public int MinDeliveryDelayMs { get; init; } = 100;
    public int MaxDeliveryDelayMs { get; init; } = 1500;
    public int MaxPending { get; init; } = 128;
    public int Workers { get; init; } = 2;
    public int MaxCallbackAttempts { get; init; } = 4;
    public bool EnableFaultScenarios { get; init; }
    public bool EnableTestLabControl { get; init; }

    public void Validate()
    {
        if (string.IsNullOrWhiteSpace(Name) || Name.Length > 64
            || SubmitTokenSha256.Length != 64 || !SubmitTokenSha256.All(Uri.IsHexDigit)
            || DlrToken.Length != 64 || !DlrToken.All(Uri.IsHexDigit)
            || !Uri.TryCreate(CallbackUrl, UriKind.Absolute, out var callback)
            || callback.Scheme is not ("http" or "https")
            || callback.Host is not ("127.0.0.1" or "[::1]")
            || callback.AbsolutePath != "/internal/simulator/dlr" || callback.Query.Length != 0
            || callback.UserInfo.Length != 0 || callback.Fragment.Length != 0
            || SubmissionsPerSecond is < 1 or > 1000 || ResponseDelayMs is < 0 or > 10_000
            || SubmitFailurePercent is < 0 or > 100 || DeliverySuccessPercent is < 0 or > 100
            || MinDeliveryDelayMs < 0 || MaxDeliveryDelayMs < MinDeliveryDelayMs || MaxDeliveryDelayMs > 60_000
            || MaxPending is < 1 or > 4096 || Workers is < 1 or > 8 || MaxCallbackAttempts is < 1 or > 8)
            throw new InvalidOperationException("Invalid provider simulator settings.");
    }
}
