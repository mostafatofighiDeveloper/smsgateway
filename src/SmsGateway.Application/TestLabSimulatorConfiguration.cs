namespace SmsGateway.Application;

public sealed record SimulatorConfigurationInput(
    string Name,
    string Protocol,
    string Endpoint,
    int Tps,
    int MaxPending,
    int ResponseDelayMs,
    int SubmitFailurePercent,
    int DeliverySuccessPercent,
    int MinDeliveryDelayMs,
    int MaxDeliveryDelayMs);

public sealed record SimulatorConfigurationVersion(
    Guid SimulatorId,
    int Version,
    string Name,
    string Protocol,
    string Endpoint,
    int Tps,
    int MaxPending,
    int ResponseDelayMs,
    int SubmitFailurePercent,
    int DeliverySuccessPercent,
    int MinDeliveryDelayMs,
    int MaxDeliveryDelayMs,
    string DesiredState,
    DateTime RecordedAtUtc);

public sealed class SimulatorConfigurationNotFoundException : Exception { }
public sealed class SimulatorConfigurationVersionConflictException(int currentVersion) : Exception
{
    public int CurrentVersion { get; } = currentVersion;
}
public sealed class SimulatorConfigurationStateConflictException(string message) : Exception(message);
