using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.RegularExpressions;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Data.SqlClient;
using SmsGateway.Application;
using SmsGateway.Contracts;
using SmsGateway.Infrastructure;

namespace SmsGateway.Api;

internal static class TestLabSimulatorManagementEndpoint
{
    private static readonly Regex NamePattern = new(@"\A[A-Za-z0-9][A-Za-z0-9._ -]{0,63}\z", RegexOptions.CultureInvariant);

    internal static void MapTestLabSimulatorManagement(this WebApplication app)
    {
        app.MapGet("/api/v1/internal/test-lab/simulators", List);
        app.MapPost("/api/v1/internal/test-lab/simulators", Create).WithMetadata(new RequestSizeLimitAttribute(4096));
        app.MapPut("/api/v1/internal/test-lab/simulators/{id:guid}", Update).WithMetadata(new RequestSizeLimitAttribute(4096));
        app.MapPost("/api/v1/internal/test-lab/simulators/{id:guid}/clone", Clone).WithMetadata(new RequestSizeLimitAttribute(1024));
        app.MapPost("/api/v1/internal/test-lab/simulators/{id:guid}/commands", Command).WithMetadata(new RequestSizeLimitAttribute(1024));
    }

    private static async Task<IResult> List(HttpContext context, IConfiguration configuration, IHttpClientFactory clients, CancellationToken token)
    {
        if (!Authorized(context, configuration)) return Results.Unauthorized();
        var store = Store(configuration);
        if (store is null) return Results.StatusCode(503);
        try
        {
            var versions = await store.ListAsync(token);
            var items = new List<TestLabSimulatorView>(versions.Count);
            foreach (var version in versions)
            {
                var dto = ToContract(version);
                var (state, runtime) = await ReadRuntimeAsync(dto, configuration, clients, token);
                items.Add(new(dto, state, runtime));
            }
            return Results.Ok(items);
        }
        catch (SqlException) { return Results.StatusCode(503); }
    }

    private static async Task<IResult> Create(HttpContext context, TestLabSimulatorInput input,
        IConfiguration configuration, IHttpClientFactory clients, CancellationToken token)
    {
        if (!Authorized(context, configuration)) return Results.Unauthorized();
        if (!Validate(input, out var validationError)) return Results.BadRequest(new { error = validationError });
        var store = Store(configuration);
        if (store is null) return Results.StatusCode(503);
        try
        {
            var stored = await store.CreateAsync(Guid.NewGuid(), ToApplicationInput(Normalize(input)), Actor(configuration), token);
            var version = ToContract(stored);
            var (state, runtime) = await ApplyRuntimeAsync(version, configuration, clients, token);
            return Results.Json(new TestLabSimulatorView(version, state, runtime), statusCode: 201);
        }
        catch (SimulatorConfigurationStateConflictException conflict) { return Results.Conflict(new { error = conflict.Message }); }
        catch (SqlException error) when (error.Number is 2601 or 2627)
        { return Results.Conflict(new { error = "نام یا endpoint فعال از قبل ثبت شده است." }); }
        catch (SqlException) { return Results.StatusCode(503); }
    }

    private static async Task<IResult> Update(HttpContext context, Guid id, TestLabSimulatorUpdate request,
        IConfiguration configuration, IHttpClientFactory clients, CancellationToken token)
    {
        if (!Authorized(context, configuration)) return Results.Unauthorized();
        if (request.ExpectedVersion <= 0) return Results.BadRequest(new { error = "نسخهٔ مورد انتظار نامعتبر است." });
        if (!Validate(request.Input, out var validationError)) return Results.BadRequest(new { error = validationError });
        var store = Store(configuration);
        if (store is null) return Results.StatusCode(503);
        try
        {
            var stored = await store.UpdateAsync(id, request.ExpectedVersion, ToApplicationInput(Normalize(request.Input)), Actor(configuration), token);
            var version = ToContract(stored);
            var (state, runtime) = await ApplyRuntimeAsync(version, configuration, clients, token);
            return Results.Ok(new TestLabSimulatorView(version, state, runtime));
        }
        catch (SimulatorConfigurationNotFoundException) { return Results.NotFound(); }
        catch (SimulatorConfigurationVersionConflictException conflict) { return Results.Conflict(new { currentVersion = conflict.CurrentVersion }); }
        catch (SimulatorConfigurationStateConflictException conflict) { return Results.Conflict(new { error = conflict.Message }); }
        catch (SqlException error) when (error.Number is 2601 or 2627)
        { return Results.Conflict(new { error = "نام یا endpoint فعال از قبل ثبت شده است." }); }
        catch (SqlException) { return Results.StatusCode(503); }
    }

    private static async Task<IResult> Clone(HttpContext context, Guid id, TestLabSimulatorClone request,
        IConfiguration configuration, IHttpClientFactory clients, CancellationToken token)
    {
        if (!Authorized(context, configuration)) return Results.Unauthorized();
        var cloneName = request.Name ?? "";
        if (request.ExpectedVersion <= 0 || !NamePattern.IsMatch(cloneName)
            || !Uri.TryCreate(request.Endpoint, UriKind.Absolute, out var endpoint) || !IsLoopback(endpoint))
            return Results.BadRequest(new { error = "نام یا endpoint محلی نامعتبر است." });
        var store = Store(configuration);
        if (store is null) return Results.StatusCode(503);
        try
        {
            var stored = await store.CloneAsync(id, request.ExpectedVersion, cloneName,
                NormalizeEndpoint(endpoint), Actor(configuration), token);
            var version = ToContract(stored);
            var (state, runtime) = await ReadRuntimeAsync(version, configuration, clients, token);
            return Results.Json(new TestLabSimulatorView(version, state, runtime), statusCode: 201);
        }
        catch (SimulatorConfigurationStateConflictException conflict) { return Results.Conflict(new { error = conflict.Message }); }
        catch (SimulatorConfigurationNotFoundException) { return Results.NotFound(); }
        catch (SimulatorConfigurationVersionConflictException conflict) { return Results.Conflict(new { currentVersion = conflict.CurrentVersion }); }
        catch (SqlException error) when (error.Number is 2601 or 2627)
        { return Results.Conflict(new { error = "نام یا endpoint فعال از قبل ثبت شده است." }); }
        catch (SqlException) { return Results.StatusCode(503); }
    }

    private static async Task<IResult> Command(HttpContext context, Guid id, TestLabSimulatorCommand request,
        IConfiguration configuration, IHttpClientFactory clients, CancellationToken token)
    {
        if (!Authorized(context, configuration)) return Results.Unauthorized();
        if (request.ExpectedVersion <= 0 || request.Action is not ("start" or "stop" or "drain" or "disable" or "enable"))
            return Results.BadRequest(new { error = "فرمان یا نسخه نامعتبر است." });
        var store = Store(configuration);
        if (store is null) return Results.StatusCode(503);
        try
        {
            var stored = await store.ChangeStateAsync(id, request.ExpectedVersion, request.Action, Actor(configuration), token);
            var version = ToContract(stored);
            var (state, runtime) = await ApplyRuntimeAsync(version, configuration, clients, token);
            return Results.Ok(new TestLabSimulatorView(version, state, runtime));
        }
        catch (SimulatorConfigurationNotFoundException) { return Results.NotFound(); }
        catch (SimulatorConfigurationVersionConflictException conflict) { return Results.Conflict(new { currentVersion = conflict.CurrentVersion }); }
        catch (SimulatorConfigurationStateConflictException conflict) { return Results.Conflict(new { error = conflict.Message }); }
        catch (SqlException) { return Results.StatusCode(503); }
    }

    private static async Task<(string State, TestLabSimulatorRuntimeStats? Runtime)> ApplyRuntimeAsync(
        TestLabSimulatorVersion version, IConfiguration configuration, IHttpClientFactory clients, CancellationToken token)
    {
        var access = FindAccess(version, configuration);
        if (access is null) return ("NOT_CONFIGURED", null);
        using var client = clients.CreateClient("test-lab-simulators");
        using var configure = new HttpRequestMessage(HttpMethod.Put, new Uri(access.Endpoint, "/admin/config"))
        {
            Content = JsonContent.Create(new
            {
                version = version.Version, name = version.Name, tps = version.Tps, maxPending = version.MaxPending,
                responseDelayMs = version.ResponseDelayMs, submitFailurePercent = version.SubmitFailurePercent,
                deliverySuccessPercent = version.DeliverySuccessPercent, minDeliveryDelayMs = version.MinDeliveryDelayMs,
                maxDeliveryDelayMs = version.MaxDeliveryDelayMs, desiredState = version.DesiredState
            })
        };
        configure.Headers.Authorization = new AuthenticationHeaderValue("Bearer", access.Token);
        try
        {
            using var configured = await client.SendAsync(configure, token);
            if (configured.StatusCode == HttpStatusCode.NotFound) return ("NOT_IMPLEMENTED", null);
            if (!configured.IsSuccessStatusCode) return (configured.StatusCode == HttpStatusCode.Conflict ? "VERSION_CONFLICT" : "UNAVAILABLE", null);
            return await ReadRuntimeAsync(version, configuration, clients, token);
        }
        catch (Exception error) when (!token.IsCancellationRequested && error is HttpRequestException or TaskCanceledException)
        { return ("UNAVAILABLE", null); }
    }

    private static async Task<(string State, TestLabSimulatorRuntimeStats? Runtime)> ReadRuntimeAsync(
        TestLabSimulatorVersion version, IConfiguration configuration, IHttpClientFactory clients, CancellationToken token)
    {
        var access = FindAccess(version, configuration);
        if (access is null) return ("NOT_CONFIGURED", null);
        using var request = new HttpRequestMessage(HttpMethod.Get, new Uri(access.Endpoint, "/admin/status"));
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", access.Token);
        using var client = clients.CreateClient("test-lab-simulators");
        try
        {
            using var response = await client.SendAsync(request, token);
            if (response.StatusCode == HttpStatusCode.NotFound) return ("NOT_IMPLEMENTED", null);
            if (!response.IsSuccessStatusCode) return ("UNAVAILABLE", null);
            var stats = await response.Content.ReadFromJsonAsync<TestLabSimulatorRuntimeStats>(token);
            if (stats is null) return ("INVALID_RESPONSE", null);
            if (stats.Name != version.Name) return ("IDENTITY_MISMATCH", stats);
            if (stats.ConfigurationVersion != version.Version) return ("VERSION_MISMATCH", stats);
            if (stats.State != version.DesiredState && !(version.DesiredState == "Draining" && stats.State == "Stopped" && stats.Remaining == 0))
                return ("STATE_MISMATCH", stats);
            return ("CONNECTED", stats);
        }
        catch (Exception error) when (!token.IsCancellationRequested && error is HttpRequestException or TaskCanceledException or System.Text.Json.JsonException)
        { return ("UNAVAILABLE", null); }
    }

    private static TestLabSimulatorProfile? FindAccess(TestLabSimulatorVersion version, IConfiguration configuration)
    {
        var profiles = configuration.GetSection("TestLab:Simulators").Get<TestLabSimulatorProfile[]>() ?? [];
        var match = profiles.FirstOrDefault(profile => profile.Endpoint is { IsAbsoluteUri: true }
            && profile.Endpoint.GetLeftPart(UriPartial.Authority).Equals(version.Endpoint, StringComparison.OrdinalIgnoreCase)
            && profile.Token is { Length: 64 } && profile.Token.All(Uri.IsHexDigit));
        if (match is not null) return match;
        var routes = configuration.GetSection("DispatchScheduling:Routes").Get<SimulatorRoute[]>() ?? [];
        var route = routes.FirstOrDefault(profile => profile.Endpoint is { IsAbsoluteUri: true }
            && profile.Endpoint.GetLeftPart(UriPartial.Authority).Equals(version.Endpoint, StringComparison.OrdinalIgnoreCase)
            && profile.Token is { Length: 64 } && profile.Token.All(Uri.IsHexDigit));
        return route is null ? null : new TestLabSimulatorProfile(route.Name, route.Endpoint, route.Tps, route.Priority, route.Token);
    }

    private static bool Authorized(HttpContext context, IConfiguration configuration) =>
        context.Request.IsHttps && context.Request.Host.Host.Equals("localhost", StringComparison.OrdinalIgnoreCase)
        && context.Connection.RemoteIpAddress is { } address
        && IPAddress.IsLoopback(address.IsIPv4MappedToIPv6 ? address.MapToIPv4() : address)
        && context.RequestServices.GetRequiredService<IHostEnvironment>().IsDevelopment()
        && configuration.GetValue<bool>("TestLab:Enabled")
        && TrustedClientAuthentication.IsAuthorized(context, configuration.GetSection("TestLab:TrustedClient"));

    private static SqlTestLabSimulatorStore? Store(IConfiguration configuration)
    {
        var connection = configuration.GetConnectionString("SmsGateway");
        return string.IsNullOrWhiteSpace(connection) ? null : new SqlTestLabSimulatorStore(connection);
    }

    private static string Actor(IConfiguration configuration)
    {
        var actor = configuration["TestLab:TrustedClient:Actor"];
        return actor is { Length: > 0 and <= 128 } ? actor : "local-test-lab";
    }

    private static bool Validate(TestLabSimulatorInput input, out string? error)
    {
        error = null;
        if (input is null || !NamePattern.IsMatch(input.Name ?? "") || input.Protocol != "HTTP"
            || !Uri.TryCreate(input.Endpoint, UriKind.Absolute, out var endpoint) || !IsLoopback(endpoint)
            || input.Tps is < 1 or > 1000 || input.MaxPending is < 1 or > 4096
            || input.ResponseDelayMs is < 0 or > 10_000 || input.SubmitFailurePercent is < 0 or > 100
            || input.DeliverySuccessPercent is < 0 or > 100 || input.MinDeliveryDelayMs is < 0 or > 60_000
            || input.MaxDeliveryDelayMs < input.MinDeliveryDelayMs || input.MaxDeliveryDelayMs > 60_000)
        { error = "تنظیمات خارج از محدودهٔ مجاز HTTP loopback است."; return false; }
        return true;
    }

    private static bool IsLoopback(Uri endpoint) => endpoint.IsAbsoluteUri && endpoint.Scheme == Uri.UriSchemeHttp
        && endpoint.Host is "127.0.0.1" or "[::1]" && endpoint.Port is >= 1024 and <= 65535
        && endpoint.AbsolutePath == "/" && endpoint.Query.Length == 0 && endpoint.UserInfo.Length == 0 && endpoint.Fragment.Length == 0;

    private static TestLabSimulatorInput Normalize(TestLabSimulatorInput input) => input with { Endpoint = NormalizeEndpoint(new Uri(input.Endpoint)) };
    private static SimulatorConfigurationInput ToApplicationInput(TestLabSimulatorInput input) => new(input.Name,input.Protocol,input.Endpoint,
        input.Tps,input.MaxPending,input.ResponseDelayMs,input.SubmitFailurePercent,input.DeliverySuccessPercent,
        input.MinDeliveryDelayMs,input.MaxDeliveryDelayMs);
    private static TestLabSimulatorVersion ToContract(SimulatorConfigurationVersion version) => new(version.SimulatorId,
        version.Version,version.Name,version.Protocol,version.Endpoint,version.Tps,version.MaxPending,version.ResponseDelayMs,
        version.SubmitFailurePercent,version.DeliverySuccessPercent,version.MinDeliveryDelayMs,version.MaxDeliveryDelayMs,
        version.DesiredState,version.RecordedAtUtc);
    private static string NormalizeEndpoint(Uri endpoint) => endpoint.GetLeftPart(UriPartial.Authority);
}
