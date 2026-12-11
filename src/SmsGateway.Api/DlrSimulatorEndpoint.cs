using System.Net;
using System.Security.Cryptography;
using System.Text;
using Microsoft.AspNetCore.Mvc;
using RabbitMQ.Client.Exceptions;
using SmsGateway.Infrastructure;

namespace SmsGateway.Api;

public static class DlrSimulatorEndpoint
{
    public static void MapDlrSimulator(this WebApplication app)
    {
        var settings = app.Configuration.GetSection("DlrProcessing:Simulator");
        if (!app.Environment.IsDevelopment() || !settings.GetValue<bool>("Enabled")) return;
        var broker = app.Services.GetRequiredService<DlrProcessingOptions>();
        var profiles = settings.GetSection("Providers").GetChildren().ToArray();
        if (profiles.Length == 0) profiles = [settings];
        var identities = profiles.Select(profile =>
        {
            var account = profile["ProviderAccount"];
            var hash = profile["TokenSha256"];
            if (account is not { Length: > 0 and <= 128 } || account.Any(c => c is < '!' or > '~')
                || hash is not { Length: 64 } || !hash.All(Uri.IsHexDigit))
                throw new InvalidOperationException("The DLR simulator requires a provider account and token hash.");
            return (Account: account, Hash: Convert.FromHexString(hash));
        }).ToArray();
        if (identities.Length > 16 || identities.Select(i => i.Account).Distinct(StringComparer.Ordinal).Count() != identities.Length
            || identities.Select(i => Convert.ToHexString(i.Hash)).Distinct().Count() != identities.Length)
            throw new InvalidOperationException("The DLR simulator identities must be distinct and limited to 16.");

        app.MapPost("/internal/simulator/dlr", async (HttpContext context, SimulatorReceipt request, CancellationToken token) =>
        {
            var authorization = context.Request.Headers.Authorization.ToString();
            if (context.Connection.RemoteIpAddress is not { } address || !IPAddress.IsLoopback(address)
                || !authorization.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase) || authorization.Length != 71)
                return Results.Unauthorized();
            var provided = SHA256.HashData(Encoding.UTF8.GetBytes(authorization[7..]));
            string? account = null;
            foreach (var identity in identities)
                if (CryptographicOperations.FixedTimeEquals(identity.Hash, provided)) account = identity.Account;
            if (account is null) return Results.Unauthorized();
            if (request.ReceiptId == Guid.Empty || request.ReceivedAt.Kind != DateTimeKind.Utc
                || request.Payload is not { Length: > 0 and <= 8192 }) return Results.BadRequest();

            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
            timeout.CancelAfter(TimeSpan.FromSeconds(5));
            try
            {
                await using var connection = await broker.Broker.CreateConnectionAsync(timeout.Token);
                await using var ingress = await QuorumDlrIngress.OpenAsync(connection, broker.Queue, timeout.Token);
                await ingress.AcceptAsync(new DlrReceipt(request.ReceiptId, account, request.Payload, request.ReceivedAt), timeout.Token);
                return Results.NoContent();
            }
            catch (Exception error) when (error is RabbitMQClientException or TimeoutException or IOException or OperationCanceledException)
            {
                return Results.StatusCode(StatusCodes.Status503ServiceUnavailable);
            }
        }).WithMetadata(new RequestSizeLimitAttribute(16_384));
    }

    public sealed record SimulatorReceipt(Guid ReceiptId, byte[] Payload, DateTime ReceivedAt);
}
