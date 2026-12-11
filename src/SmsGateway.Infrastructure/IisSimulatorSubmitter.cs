using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.Json;
using SmsGateway.Application;
using SmsGateway.Domain;

namespace SmsGateway.Infrastructure;

/// <summary>HTTP adapter for the local provider simulator. A non-202 response leaves the outcome ambiguous.</summary>
public sealed class IisSimulatorSubmitter : ISmsSubmitter, IDisposable
{
    private readonly HttpClient client;
    private readonly Uri endpoint;
    private readonly string token;
    private readonly long providerAccountId;

    public IisSimulatorSubmitter(Uri endpoint, string token, long providerAccountId)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(providerAccountId);
        if (!endpoint.IsAbsoluteUri || endpoint.Scheme is not ("http" or "https")
            || endpoint.Host is not ("127.0.0.1" or "[::1]")
            || endpoint.PathAndQuery != "/submit" || endpoint.UserInfo.Length != 0 || endpoint.Fragment.Length != 0)
            throw new ArgumentException("The simulator endpoint must be a loopback /submit URL.", nameof(endpoint));
        if (token.Length != 64 || !token.All(Uri.IsHexDigit))
            throw new ArgumentException("A simulator submit token is required.", nameof(token));
        this.endpoint = endpoint;
        this.token = token;
        this.providerAccountId = providerAccountId;
        client = new HttpClient(new HttpClientHandler { AllowAutoRedirect = false, UseProxy = false })
        {
            Timeout = TimeSpan.FromSeconds(15),
            MaxResponseContentBufferSize = 8192
        };
    }

    public async Task<ProviderSubmitResponse> SubmitAsync(SendAttempt attempt, CancellationToken cancellationToken)
    {
        if (attempt.ProviderAccountId != providerAccountId)
            throw new InvalidOperationException("The send attempt belongs to a different simulator account.");
        using var request = new HttpRequestMessage(HttpMethod.Post, endpoint)
        {
            Content = JsonContent.Create(new { requestId = attempt.Id })
        };
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        using var response = await client.SendAsync(request, cancellationToken);
        if (response.StatusCode != HttpStatusCode.Accepted)
            throw new HttpRequestException("The simulator did not confirm acceptance.", null, response.StatusCode);

        var evidence = await response.Content.ReadAsByteArrayAsync(cancellationToken);
        using var document = JsonDocument.Parse(evidence);
        if (document.RootElement.ValueKind != JsonValueKind.Object
            || !document.RootElement.TryGetProperty("providerMessageId", out var value)
            || value.ValueKind != JsonValueKind.String
            || value.GetString() is not { Length: 32 } externalId || !externalId.All(Uri.IsHexDigit))
            throw new InvalidDataException("The accepted simulator response did not contain a valid message ID.");
        return new ProviderSubmitResponse(AttemptState.Accepted, externalId, evidence);
    }

    public void Dispose() => client.Dispose();
}
