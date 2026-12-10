using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;

internal sealed class ConfirmationCutRelay : IAsyncDisposable
{
    private const ushort PublishConfirm = 3;
    private const int MaxFrameBytes = 1024 * 1024;
    private readonly TcpListener listener = new(IPAddress.Loopback, 0);
    private readonly CancellationTokenSource stop = new();
    private readonly TaskCompletionSource cut = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource intercepted = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource<bool>? release;
    private readonly Task running;

    public ConfirmationCutRelay(IPEndPoint broker, bool pauseConfirmation = false)
    {
        if (pauseConfirmation)
            release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        listener.Start();
        running = RunAsync(broker);
    }

    public IPEndPoint Endpoint => (IPEndPoint)listener.LocalEndpoint;
    public Task Cut => cut.Task;
    public Task ConfirmationIntercepted => intercepted.Task;

    public void ReleaseConfirmation() => release?.TrySetResult(true);
    public void DiscardConfirmation() => release?.TrySetResult(false);

    private async Task RunAsync(IPEndPoint broker)
    {
        var connections = new List<Task>();
        try
        {
            while (!stop.IsCancellationRequested)
            {
                var client = await listener.AcceptTcpClientAsync(stop.Token);
                connections.Add(ForwardAsync(client, broker));
            }
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested) { }
        finally { await Task.WhenAll(connections); }
    }

    private async Task ForwardAsync(TcpClient client, IPEndPoint broker)
    {
        using (client)
        using (var upstream = new TcpClient())
        using (var connection = CancellationTokenSource.CreateLinkedTokenSource(stop.Token))
        {
            try
            {
                await upstream.ConnectAsync(broker, connection.Token);
                var down = client.GetStream();
                var up = upstream.GetStream();
                var outbound = down.CopyToAsync(up, connection.Token);
                var inbound = ReadBrokerFramesAsync(client, up, down, connection.Token);
                var finished = await Task.WhenAny(outbound, inbound);
                try { await finished; }
                finally
                {
                    await connection.CancelAsync();
                    await Task.WhenAll(outbound, inbound);
                }
            }
            catch (OperationCanceledException) when (connection.IsCancellationRequested) { }
            catch (EndOfStreamException) { }
            catch (IOException) when (cut.Task.IsCompletedSuccessfully) { }
            catch (ObjectDisposedException) when (cut.Task.IsCompletedSuccessfully) { }
            catch (Exception error)
            {
                var testSignal = release is null ? cut : intercepted;
                testSignal.TrySetException(error);
                throw;
            }
        }
    }

    private async Task ReadBrokerFramesAsync(TcpClient client, NetworkStream source, NetworkStream target,
        CancellationToken token)
    {
        // RabbitMQ Streams frames have a four byte size followed by a two byte command key.
        var header = new byte[4];
        while (true)
        {
            await source.ReadExactlyAsync(header, token);
            var size = BinaryPrimitives.ReadInt32BigEndian(header);
            if (size is < 4 or > MaxFrameBytes)
                throw new InvalidDataException($"Unexpected stream frame length: {size}.");
            var frame = new byte[size];
            await source.ReadExactlyAsync(frame, token);
            if (BinaryPrimitives.ReadUInt16BigEndian(frame) == PublishConfirm)
            {
                if (release is null)
                {
                    client.LingerState = new LingerOption(true, 0);
                    client.Close();
                    cut.TrySetResult();
                    return;
                }

                intercepted.TrySetResult();
                if (!await release.Task.WaitAsync(token))
                    continue;
            }

            await target.WriteAsync(header, token);
            await target.WriteAsync(frame, token);
        }
    }

    public async ValueTask DisposeAsync()
    {
        await stop.CancelAsync();
        try { await running; }
        finally
        {
            listener.Stop();
            stop.Dispose();
        }
    }
}
