using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using Microsoft.Data.SqlClient;
using SmsGateway.Domain;
using SmsGateway.Infrastructure;

namespace SmsGateway.Api;

public sealed record TextAdmissionRequest(string Recipient, string Sender, string Text);

public static class TextAdmissionEndpoint
{
    public static async Task<IResult> Handle(HttpContext context, TextAdmissionRequest request,
        IConfiguration configuration, CancellationToken token)
    {
        var client = configuration.GetSection("Admission:TrustedClient");
        if (!TrustedClientAuthentication.IsAuthorized(context, client)) return Results.Unauthorized();
        return await AdmitAsync(request, context.Request.Headers["Idempotency-Key"].ToString(), client, configuration, 255, token);
    }

    internal static async Task<IResult> AdmitAsync(TextAdmissionRequest request, string key,
        IConfiguration client, IConfiguration configuration, int maximumParts, CancellationToken token)
    {
        if (!Regex.IsMatch(key, @"\A[A-Za-z0-9._:-]{1,128}\z")
            || request.Recipient is null || !Regex.IsMatch(request.Recipient, @"\A\+[1-9][0-9]{1,14}\z")
            || request.Sender is null || !Regex.IsMatch(request.Sender, @"\A[A-Za-z0-9]{3,15}\z")
            || string.IsNullOrEmpty(request.Text) || request.Text.Length > 16_000)
            return Failure(422, "invalid_text_admission");

        var customer = client.GetValue<long>("CustomerId");
        var price = client.GetValue<long>("UnitPriceMinor");
        var policy = client.GetValue<long>("PolicyVersionId");
        var scope = client["Scope"];
        var currency = client["Currency"];
        var connection = configuration.GetConnectionString("SmsGateway");
        if (customer <= 0 || price <= 0 || price > long.MaxValue / 255 || policy <= 0
            || scope is null || !Regex.IsMatch(scope, @"\A[A-Za-z0-9._:-]{1,128}\z")
            || currency is null || !Regex.IsMatch(currency, @"\A[A-Z]{3}\z") || string.IsNullOrEmpty(connection))
            return Failure(503, "admission_unavailable");

        var hash = SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(request));
        IReadOnlyList<SmsEncodedPart> parts;
        var segmentIdentity = SHA256.HashData(Encoding.UTF8.GetBytes(
            $"{customer}:{scope}:{key}:{Convert.ToHexString(hash)}"));
        try { parts = SmsTextSegmenter.Segment(request.Text, segmentIdentity); }
        catch (ArgumentException) { return Failure(422, "unsupported_text_or_length"); }
        if (parts.Count > maximumParts) return Failure(422, "test_lab_part_limit");
        try
        {
            var result = await new SqlAdmission(connection).AdmitTextAsync(customer, scope, key, hash,
                request.Recipient, request.Sender, JsonSerializer.Serialize(parts), currency, price, policy, token);
            if (result.ErrorCode is { } error)
                return Failure(error == "idempotency_conflict" ? 409
                    : error == "publication_route_unavailable" ? 503 : 422, error);
            return Results.Ok(new { result.SubmissionId, result.IsReplay, parts = parts.Count, status = "pending_publication" });
        }
        catch (SqlException) { return Failure(503, "admission_outcome_unavailable_retry_same_key"); }
    }

    private static IResult Failure(int status, string code) => Results.Problem(statusCode: status,
        extensions: new Dictionary<string, object?> { ["code"] = code });
}
