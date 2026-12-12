using System.Net;
using System.Security.Cryptography;
using System.Text;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.RateLimiting;

var builder = WebApplication.CreateBuilder(args);
var settings = builder.Configuration.GetRequiredSection("Simulator").Get<SimulatorSettings>()
    ?? throw new InvalidOperationException("Simulator settings are required.");
settings.Validate();
builder.Services.AddSingleton(settings);
builder.Services.AddSingleton<SimulatorQueue>();
builder.Services.AddHostedService<DeliveryWorker>();
builder.Services.AddRateLimiter(options =>
{
    options.RejectionStatusCode = StatusCodes.Status429TooManyRequests;
    options.AddConcurrencyLimiter("submit", limiter => limiter.PermitLimit = 32);
});
builder.Services.AddHttpClient("delivery", client => client.Timeout = TimeSpan.FromSeconds(4))
    .ConfigurePrimaryHttpMessageHandler(() => new HttpClientHandler { AllowAutoRedirect = false, UseProxy = false });

var app = builder.Build();
app.Use(async (context, next) =>
{
    var ip = context.Connection.RemoteIpAddress;
    if (ip is null || !IPAddress.IsLoopback(ip.IsIPv4MappedToIPv6 ? ip.MapToIPv4() : ip))
    {
        context.Response.StatusCode = 403;
        return;
    }
    await next();
});
app.UseDefaultFiles();
app.UseStaticFiles();
app.UseRateLimiter();
app.MapGet("/stats", (SimulatorQueue queue) => Results.Ok(queue.Stats()));
var expected = Convert.FromHexString(settings.SubmitTokenSha256);
bool Authorized(HttpContext context)
{
    var authorization = context.Request.Headers.Authorization.ToString();
    return authorization.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase) && authorization.Length == 71
        && CryptographicOperations.FixedTimeEquals(expected, SHA256.HashData(Encoding.UTF8.GetBytes(authorization[7..])));
}
if (settings.EnableTestLabControl)
{
app.MapGet("/admin/status", (HttpContext context, SimulatorQueue queue) =>
    Authorized(context) ? Results.Ok(queue.Stats()) : Results.Unauthorized());
app.MapPut("/admin/config", (HttpContext context, SimulatorRuntimeConfiguration configuration, SimulatorQueue queue) =>
{
    if (!Authorized(context)) return Results.Unauthorized();
    try { return Results.Ok(queue.Apply(configuration)); }
    catch (InvalidOperationException) { return Results.Conflict(new { error = "The version is stale or conflicting." }); }
    catch (ArgumentException) { return Results.BadRequest(new { error = "Configuration is invalid or unsupported." }); }
}).WithMetadata(new RequestSizeLimitAttribute(2048));
}
app.MapPost("/submit", async (HttpContext context, SimulatedSubmission request, SimulatorQueue queue, CancellationToken token) =>
{
    if (!Authorized(context)) return Results.Unauthorized();
    if (request.RequestId == Guid.Empty) return Results.BadRequest();
    var fault = context.Request.Headers["X-Simulator-Scenario"].ToString();
    if (fault.Length != 0)
    {
        if (!settings.EnableFaultScenarios) return Results.BadRequest();
        switch (fault)
        {
            case "reject":
                return Results.Json(new { code = "definitive_nonacceptance", request.RequestId }, statusCode: 422);
            case "timeout":
                await Task.Delay(TimeSpan.FromSeconds(5), token);
                return Results.StatusCode(503);
            case "malformed":
                return Results.Text("{invalid-json", "application/json", statusCode: 202);
            default:
                return Results.BadRequest();
        }
    }

    var admission = queue.Submit(request.RequestId);
    if (admission.Status == 429) context.Response.Headers.RetryAfter = "1";
    if (admission.Status != 202) return Results.StatusCode(admission.Status);
    var responseDelay = queue.ResponseDelayMilliseconds;
    if (responseDelay > 0) await Task.Delay(responseDelay, token);
    return Results.Json(new { admission.ProviderMessageId }, statusCode: 202);
}).RequireRateLimiting("submit").WithMetadata(new RequestSizeLimitAttribute(1024));
app.Run();

internal sealed record SimulatedSubmission(Guid RequestId);
