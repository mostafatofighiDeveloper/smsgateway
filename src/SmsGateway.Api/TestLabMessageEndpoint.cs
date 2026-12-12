using System.Net;
using System.Threading.RateLimiting;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Data.SqlClient;
using SmsGateway.Infrastructure;

namespace SmsGateway.Api;

public static class TestLabMessageEndpoint
{
    private static int boundedRunAttempts;
    private static readonly FixedWindowRateLimiter Limiter = new(new FixedWindowRateLimiterOptions
    {
        PermitLimit = 6, Window = TimeSpan.FromMinutes(1), AutoReplenishment = true
    });

    public static void MapTestLabMessages(this WebApplication app)
    {
        if (!app.Environment.IsDevelopment()) return;
        var routes = app.MapGroup("/api/v1/internal/test-lab/messages");
        routes.MapPost("/", Submit).WithMetadata(new RequestSizeLimitAttribute(4096));
        routes.MapGet("/{id:long}", Trace);
    }

    private static bool Enabled(HttpContext context, IConfiguration settings) =>
        context.Request.IsHttps && context.Request.Host.Host == "localhost"
        && context.Connection.RemoteIpAddress is { } ip
        && IPAddress.IsLoopback(ip.IsIPv4MappedToIPv6 ? ip.MapToIPv4() : ip)
        && settings.GetValue<bool>("TestLab:Enabled") && settings.GetValue<bool>("TestLab:Messages:Enabled");

    private static async Task<IResult> Submit(HttpContext context, LabMessage request, IConfiguration settings,
        CancellationToken token)
    {
        if (!Enabled(context, settings)) return Results.NotFound();
        if (!TrustedClientAuthentication.IsAuthorized(context, settings.GetSection("TestLab:TrustedClient"))) return Results.Unauthorized();
        if (request.Key == Guid.Empty || request.Text is not { Length: > 0 and <= 480 }) return Results.BadRequest();
        var scope = settings.GetSection("TestLab:Messages");
        var customer = scope.GetValue<long>("CustomerId");
        var dispatch = settings.GetSection("DispatchScheduling");
        if (customer <= 0 || !dispatch.GetValue<bool>("Enabled") || dispatch.GetValue<long>("CustomerId") != customer
            || dispatch.GetSection("Routes").Exists()
            || !Uri.TryCreate(dispatch["Endpoint"], UriKind.Absolute, out var endpoint)
            || endpoint.Scheme is not ("http" or "https") || endpoint.Host is not ("127.0.0.1" or "[::1]")
            || endpoint.PathAndQuery != "/submit" || endpoint.UserInfo.Length != 0 || endpoint.Fragment.Length != 0
            || scope["Scope"] != "test-lab" || !HasLocalDatabase(settings)
            || settings.GetValue<long>("Admission:TrustedClient:CustomerId") == customer)
            return Results.Problem("A dedicated simulator dispatch scope is required.", statusCode: 503);
        using var permit = Limiter.AttemptAcquire();
        if (!permit.IsAcquired) return Results.StatusCode(429);
        var maxAccepted = scope.GetValue<int>("MaxAccepted");
        if (maxAccepted > 0 && Interlocked.Increment(ref boundedRunAttempts) > maxAccepted)
            return Results.StatusCode(429);
        return await TextAdmissionEndpoint.AdmitAsync(new("+12025550123", "Cycle", request.Text),
            $"lab-{request.Key:N}", scope, settings, 3, token);
    }

    private static async Task<IResult> Trace(HttpContext context, long id, IConfiguration settings, CancellationToken token)
    {
        if (!Enabled(context, settings)) return Results.NotFound();
        if (!TrustedClientAuthentication.IsAuthorized(context, settings.GetSection("TestLab:TrustedClient"))) return Results.Unauthorized();
        var customer = settings.GetValue<long>("TestLab:Messages:CustomerId");
        var connection = settings.GetConnectionString("SmsGateway");
        if (id <= 0 || customer <= 0) return Results.BadRequest();
        if (!HasLocalDatabase(settings)) return Results.StatusCode(503);
        try
        {
            var trace = await new SqlTestLabMessageTrace(connection!).ReadAsync(customer, id, token);
            return trace is null ? Results.NotFound() : Results.Ok(trace);
        }
        catch (SqlException) { return Results.StatusCode(503); }
        catch (InvalidDataException) { return Results.StatusCode(503); }
    }

    private static bool HasLocalDatabase(IConfiguration settings)
    {
        try
        {
            var sql = new SqlConnectionStringBuilder(settings.GetConnectionString("SmsGateway"));
            return sql.DataSource.Equals(@".\MainServer", StringComparison.OrdinalIgnoreCase)
                && sql.InitialCatalog.Equals("SmsGatewayDB", StringComparison.OrdinalIgnoreCase);
        }
        catch (ArgumentException) { return false; }
    }

    private sealed record LabMessage(Guid Key, string Text);
}
