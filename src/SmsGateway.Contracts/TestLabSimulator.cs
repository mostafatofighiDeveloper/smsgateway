namespace SmsGateway.Contracts;

public sealed record TestLabSimulatorVersion(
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

public sealed record TestLabSimulatorInput(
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

public sealed record TestLabSimulatorCommand(int ExpectedVersion, string Action);
public sealed record TestLabSimulatorUpdate(int ExpectedVersion, TestLabSimulatorInput Input);
public sealed record TestLabSimulatorRuntimeStats(string Name, long Received, long Sent, int Remaining, long Failed,
    long Rejected, string State, int ConfigurationVersion, int ConfiguredTps, int MaxPending, int ResponseDelayMs,
    int SubmitFailurePercent, int DeliverySuccessPercent, int MinDeliveryDelayMs, int MaxDeliveryDelayMs);
public sealed record TestLabSimulatorView(TestLabSimulatorVersion Configuration, string RuntimeStatus,
    TestLabSimulatorRuntimeStats? Runtime);
public sealed record TestLabSimulatorClone(int ExpectedVersion, string Name, string Endpoint);
