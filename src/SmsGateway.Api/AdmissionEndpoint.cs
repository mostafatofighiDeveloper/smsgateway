using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Data.SqlClient;
using SmsGateway.Infrastructure;

namespace SmsGateway.Api;

internal static class AdmissionEndpoint
{
    internal static async Task<IResult> Handle(
        HttpContext context, AdmissionRequest request, IConfiguration configuration, CancellationToken cancellationToken)
    {
        var client = configuration.GetSection("Admission:TrustedClient");
        var expectedHash = client["Sha256"];
        var expiresAt = client.GetValue<DateTimeOffset?>("ExpiresAt");
        var token = context.Request.Headers.Authorization.ToString();
        if (!context.Request.IsHttps || expiresAt is null || expiresAt <= DateTimeOffset.UtcNow
            || expectedHash is null || !Regex.IsMatch(expectedHash, @"\A[a-fA-F0-9]{64}\z")
            || !token.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase) || token.Length != 71
            || !CryptographicOperations.FixedTimeEquals(
                SHA256.HashData(Encoding.UTF8.GetBytes(token[7..])), Convert.FromHexString(expectedHash)))
            return Results.Unauthorized();

        var key = context.Request.Headers["Idempotency-Key"].ToString();
        if (!Regex.IsMatch(key, @"\A[A-Za-z0-9._:-]{1,128}\z")
            || request.Recipient is null || !Regex.IsMatch(request.Recipient, @"\A\+[1-9][0-9]{1,14}\z")
            || request.Parts is not { Length: > 0 and <= 255 }
            || request.Parts.Any(part => part is null || part.Encoding is not (0 or 8)
                || part.Payload is null || !Regex.IsMatch(part.Payload, @"\A(?:[0-9A-Fa-f]{2}){1,140}\z")))
            return Failure(422, "invalid_admission_input");

        var customer = client.GetValue<long>("CustomerId");
        var price = client.GetValue<long>("UnitPriceMinor");
        var policy = client.GetValue<long>("PolicyVersionId");
        var scope = client["Scope"];
        var currency = client["Currency"];
        var connection = configuration.GetConnectionString("SmsGateway");
        if (customer <= 0 || price <= 0 || price > long.MaxValue / 255 || policy <= 0
            || scope is null || !Regex.IsMatch(scope, @"\A[A-Za-z0-9._:-]{1,128}\z")
            || currency is null || !Regex.IsMatch(currency, @"\A[A-Z]{3}\z")
            || string.IsNullOrEmpty(connection))
            return Failure(503, "admission_unavailable");

        var parts = request.Parts.Select(part => part with { Payload = part.Payload.ToUpperInvariant() }).ToArray();
        var canonical = JsonSerializer.SerializeToUtf8Bytes(new AdmissionRequest(request.Recipient, parts));
        try
        {
            var result = await new SqlAdmission(connection).AdmitAsync(customer, scope, key, SHA256.HashData(canonical),
                request.Recipient, JsonSerializer.Serialize(parts), currency, price, policy, cancellationToken);
            if (result.ErrorCode is { } error)
                return Failure(error switch
                {
                    "idempotency_conflict" => 409,
                    "publication_route_unavailable" => 503,
                    _ => 422
                }, error);
            return Results.Ok(new { result.SubmissionId, result.IsReplay, status = "pending_publication" });
        }
        catch (SqlException)
        {
            return Failure(503, "admission_outcome_unavailable_retry_same_key");
        }
    }

    private static IResult Failure(int status, string code) =>
        Results.Problem(statusCode: status, extensions: new Dictionary<string, object?> { ["code"] = code });
}

internal sealed record AdmissionRequest(string Recipient, AdmissionPart[] Parts);
internal sealed record AdmissionPart(short Encoding, string Payload);
