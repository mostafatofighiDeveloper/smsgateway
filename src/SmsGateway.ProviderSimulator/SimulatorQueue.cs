using System.Threading.Channels;

internal sealed record Delivery(Guid RequestId, Guid ReceiptId, string ProviderMessageId, string Outcome, DateTime ReceivedAt);
internal sealed record Admission(int Status, string? ProviderMessageId = null);

internal sealed class SimulatorQueue
{
    private readonly object gate = new();
    private readonly Channel<Delivery> deliveries;
    private readonly Dictionary<Guid, string> accepted = new();
    private readonly Queue<Guid> history = new();
    private SimulatorSettings settings;
    private string state;
    private int configurationVersion;
    private string? desiredState;
    private long received, sent, failed, rejected;
    private int remaining;
    private long second = -1;
    private int requestsThisSecond;

    public SimulatorQueue(SimulatorSettings settings)
    {
        this.settings = settings;
        state = settings.EnableTestLabControl ? "Stopped" : "Running";
        deliveries = Channel.CreateBounded<Delivery>(new BoundedChannelOptions(4096)
        { FullMode = BoundedChannelFullMode.Wait, SingleReader = false, SingleWriter = false });
    }

    public ChannelReader<Delivery> Reader => deliveries.Reader;
    public int ResponseDelayMilliseconds { get { lock (gate) return settings.ResponseDelayMs; } }
    public int NextDeliveryDelayMilliseconds()
    {
        lock (gate) return Random.Shared.Next(settings.MinDeliveryDelayMs, settings.MaxDeliveryDelayMs + 1);
    }

    public Admission Submit(Guid requestId)
    {
        lock (gate)
        {
            received++;
            if (accepted.TryGetValue(requestId, out var existing)) return new(202, existing);
            if (state != "Running") { rejected++; return new(503); }
            var now = Environment.TickCount64 / 1000;
            if (now != second)
            {
                second = now;
                requestsThisSecond = 0;
            }
            if (remaining >= settings.MaxPending || requestsThisSecond >= settings.SubmissionsPerSecond)
            {
                rejected++;
                return new(429);
            }
            requestsThisSecond++;
            var current = settings;
            if (Random.Shared.Next(100) < current.SubmitFailurePercent)
            {
                rejected++;
                return new(503);
            }
            var id = Guid.NewGuid().ToString("N");
            var outcome = Random.Shared.Next(100) < current.DeliverySuccessPercent ? "Delivered" : "Failed";
            if (!deliveries.Writer.TryWrite(new Delivery(requestId, Guid.NewGuid(), id, outcome, DateTime.UtcNow)))
                throw new InvalidOperationException("Delivery queue capacity and counters diverged.");
            remaining++;
            accepted.Add(requestId, id);
            return new(202, id);
        }
    }

    public void Complete(Guid requestId, bool acknowledged)
    {
        lock (gate)
        {
            remaining--;
            history.Enqueue(requestId);
            if (history.Count > 8192) accepted.Remove(history.Dequeue());
            if (acknowledged) sent++;
            else failed++;
            if (remaining == 0 && state == "Draining") state = "Stopped";
        }
    }

    public object Stats()
    {
        lock (gate) return new
        {
            settings.Name, received, sent, remaining, failed, rejected, state,
            configurationVersion, configuredTps = settings.SubmissionsPerSecond,
            maxPending = settings.MaxPending, responseDelayMs = settings.ResponseDelayMs,
            submitFailurePercent = settings.SubmitFailurePercent, deliverySuccessPercent = settings.DeliverySuccessPercent,
            minDeliveryDelayMs = settings.MinDeliveryDelayMs, maxDeliveryDelayMs = settings.MaxDeliveryDelayMs
        };
    }

    public object Apply(SimulatorRuntimeConfiguration configuration)
    {
        configuration.Validate();
        lock (gate)
        {
            if (configuration.Version < configurationVersion) throw new InvalidOperationException("Configuration version is stale.");
            if (configuration.Version == configurationVersion)
            {
                if (configuration.DesiredState != desiredState || configuration.Name != settings.Name || configuration.Tps != settings.SubmissionsPerSecond
                    || configuration.MaxPending != settings.MaxPending || configuration.ResponseDelayMs != settings.ResponseDelayMs
                    || configuration.SubmitFailurePercent != settings.SubmitFailurePercent
                    || configuration.DeliverySuccessPercent != settings.DeliverySuccessPercent
                    || configuration.MinDeliveryDelayMs != settings.MinDeliveryDelayMs
                    || configuration.MaxDeliveryDelayMs != settings.MaxDeliveryDelayMs)
                    throw new InvalidOperationException("The same configuration version has different content.");
                return Stats();
            }
            settings = settings with
            {
                Name = configuration.Name,
                SubmissionsPerSecond = configuration.Tps,
                MaxPending = configuration.MaxPending,
                ResponseDelayMs = configuration.ResponseDelayMs,
                SubmitFailurePercent = configuration.SubmitFailurePercent,
                DeliverySuccessPercent = configuration.DeliverySuccessPercent,
                MinDeliveryDelayMs = configuration.MinDeliveryDelayMs,
                MaxDeliveryDelayMs = configuration.MaxDeliveryDelayMs
            };
            configurationVersion = configuration.Version;
            desiredState = configuration.DesiredState;
            state = desiredState == "Draining" && remaining == 0 ? "Stopped" : desiredState;
            return Stats();
        }
    }

}

internal sealed record SimulatorRuntimeConfiguration(int Version, string Name, int Tps, int MaxPending, int ResponseDelayMs,
    int SubmitFailurePercent, int DeliverySuccessPercent, int MinDeliveryDelayMs, int MaxDeliveryDelayMs, string DesiredState)
{
    public void Validate()
    {
        if (Version < 1 || string.IsNullOrWhiteSpace(Name) || Name.Length > 64
            || Tps is < 1 or > 1000 || ResponseDelayMs is < 0 or > 10_000
            || SubmitFailurePercent is < 0 or > 100 || DeliverySuccessPercent is < 0 or > 100
            || MinDeliveryDelayMs is < 0 or > 60_000 || MaxDeliveryDelayMs < MinDeliveryDelayMs || MaxDeliveryDelayMs > 60_000
            || DesiredState is not ("Running" or "Stopped" or "Draining" or "Disabled")
            || MaxPending is < 1 or > 4096)
            throw new ArgumentException("Simulator runtime configuration is outside its supported bounds.");
    }
}
