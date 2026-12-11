using System.Net;
using System.Net.Sockets;

/// <summary>Routes one management PUT through a loopback connection that is reset at the selected boundary.</summary>
internal sealed class GrantConnectionCut(bool forwardBeforeReset) : DelegatingHandler(new HttpClientHandler())
{
    public int Attempts { get; private set; }

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken token)
    {
        if (request.Method != HttpMethod.Put)
            return await base.SendAsync(request, token);

        Attempts++;
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        using var client = new HttpClient(new SocketsHttpHandler { UseProxy = false });
        using var localRequest = new HttpRequestMessage(HttpMethod.Put,
            new Uri($"http://{listener.LocalEndpoint}{request.RequestUri!.PathAndQuery}"))
        {
            Content = new ByteArrayContent(await request.Content!.ReadAsByteArrayAsync(token))
        };
        var response = client.SendAsync(localRequest, token);
        try
        {
            using var peer = await listener.AcceptTcpClientAsync(token);
            if (await peer.GetStream().ReadAsync(new byte[4096], token) == 0)
                throw new IOException("The grant request did not reach the fault relay.");
            if (forwardBeforeReset)
            {
                using var applied = await base.SendAsync(request, token);
                applied.EnsureSuccessStatusCode();
            }
            peer.LingerState = new LingerOption(true, 0);
        }
        finally { listener.Stop(); }
        return await response;
    }
}
