using System.Threading.Channels;

internal sealed record Delivery(Guid RequestId, Guid ReceiptId, string ProviderMessageId, string Outcome, DateTime ReceivedAt);
internal sealed record Admission(int Status, string? ProviderMessageId = null);

internal sealed class SimulatorQueue(SimulatorSettings settings)
{
    private readonly object gate = new();
    private readonly Channel<Delivery> deliveries = Channel.CreateBounded<Delivery>(settings.MaxPending);
    private readonly Dictionary<Guid, string> accepted = new();
    private readonly Queue<Guid> history = new();
    private long received, sent, failed, rejected;
    private int remaining;
    private long second = -1;
    private int requestsThisSecond;

    public ChannelReader<Delivery> Reader => deliveries.Reader;

    public Admission Submit(Guid requestId)
    {
        lock (gate)
        {
            received++;
            if (accepted.TryGetValue(requestId, out var existing)) return new(202, existing);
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
            if (Random.Shared.Next(100) < settings.SubmitFailurePercent)
            {
                rejected++;
                return new(503);
            }
            var id = Guid.NewGuid().ToString("N");
            var outcome = Random.Shared.Next(100) < settings.DeliverySuccessPercent ? "Delivered" : "Failed";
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
        }
    }

    public object Stats()
    {
        lock (gate) return new { settings.Name, received, sent, remaining, failed, rejected };
    }
}
