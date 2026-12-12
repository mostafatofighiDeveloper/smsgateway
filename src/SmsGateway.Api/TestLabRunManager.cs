using System.Diagnostics;
using System.Net;
using System.Text.RegularExpressions;

namespace SmsGateway.Api;

internal sealed class TestLabRunManager : IHostedService
{
    private readonly object gate = new();
    private readonly string root;
    private Process? process;
    private Guid id;
    private string? stopFile;
    private readonly List<string> output = [];
    private DateTimeOffset started;
    private bool stopRequested;

    public string State
    {
        get
        {
            lock (gate) return id == Guid.Empty ? "IDLE" : process?.HasExited == true
                ? (process.ExitCode == 0 ? "STOPPED" : "FAILED")
                : stopRequested ? "STOPPING"
                : output.Any(line => line.StartsWith("TEST_LAB_MANAGED_READY ", StringComparison.Ordinal)) ? "RUNNING" : "STARTING";
        }
    }

    public TestLabRunManager(IHostEnvironment environment) => root = Path.GetFullPath(Path.Combine(environment.ContentRootPath, "..", ".."));

    public object Status()
    {
        lock (gate)
        {
            if (id == Guid.Empty) return new { state = "IDLE", runId = (Guid?)null, startedAtUtc = (DateTimeOffset?)null,
                panelUrl = (string?)null, completed = Array.Empty<long>(), error = (string?)null };
            var ready = output.Any(line => line.StartsWith("TEST_LAB_MANAGED_READY ", StringComparison.Ordinal));
            var completed = output.Select(line => Regex.Match(line, @"^TEST_LAB_HOSTED_PASS submission=(\d+) "))
                .Where(match => match.Success).Select(match => long.Parse(match.Groups[1].Value)).ToArray();
            var exited = process?.HasExited == true;
            var state = exited ? (process!.ExitCode == 0 ? "STOPPED" : "FAILED")
                : stopRequested ? "STOPPING" : ready ? "RUNNING" : "STARTING";
            var error = exited && process!.ExitCode != 0 ? output.LastOrDefault(line =>
                line.Contains("Exception", StringComparison.OrdinalIgnoreCase) || line.Contains("failed", StringComparison.OrdinalIgnoreCase)) : null;
            return new { state, runId = (Guid?)id, startedAtUtc = (DateTimeOffset?)started,
                panelUrl = ready && !exited ? "https://localhost:7214/Admin/TestLab" : null,
                completed, error };
        }
    }

    public bool Start(string credential)
    {
        lock (gate)
        {
            if (process is { HasExited: false }) return false;
            var script = Path.Combine(root, "scripts", "Test-FullCycle.ps1");
            var runner = Path.Combine(root, "tests", "Manual", "IisDispatch", "bin", "Release", "net10.0", "IisDispatch.dll");
            if (!File.Exists(script) || !File.Exists(runner)) throw new InvalidOperationException("Test Lab runner has not been built.");
            var run = Guid.NewGuid();
            var directory = Path.Combine(Path.GetTempPath(), "smsgateway-test-runs");
            Directory.CreateDirectory(directory);
            var marker = Path.Combine(directory, run.ToString("N") + ".stop");
            var start = new ProcessStartInfo("pwsh") { WorkingDirectory = root, UseShellExecute = false,
                CreateNoWindow = true, RedirectStandardOutput = true, RedirectStandardError = true };
            foreach (var arg in new[] { "-NoProfile", "-File", script, "-TestLabParts", "1", "-TestLabHosted", "-TestLabManaged" })
                start.ArgumentList.Add(arg);
            start.Environment["CYCLE_STOP_FILE"] = marker;
            start.Environment["CYCLE_CREDENTIAL"] = credential;
            start.Environment["ASPNETCORE_ENVIRONMENT"] = "Development";
            process?.Dispose();
            var next = new Process { StartInfo = start, EnableRaisingEvents = true };
            output.Clear();
            next.OutputDataReceived += (_, line) => Record(line.Data);
            next.ErrorDataReceived += (_, line) => Record(line.Data);
            next.Exited += (_, _) => { try { File.Delete(marker); } catch (IOException) { } };
            try
            {
                if (!next.Start()) throw new InvalidOperationException("Could not start isolated test runner.");
            }
            catch { next.Dispose(); process = null; id = Guid.Empty; stopFile = null; throw; }
            process = next;
            id = run;
            stopFile = marker;
            started = DateTimeOffset.UtcNow;
            stopRequested = false;
            next.BeginOutputReadLine();
            next.BeginErrorReadLine();
            return true;
        }
    }

    public bool Stop(Guid run)
    {
        lock (gate)
        {
            if (run != id || process is null || process.HasExited || stopFile is null) return false;
            File.WriteAllText(stopFile, "stop");
            stopRequested = true;
            return true;
        }
    }

    private void Record(string? line)
    {
        if (string.IsNullOrEmpty(line)) return;
        if (!line.StartsWith("TEST_LAB_", StringComparison.Ordinal)
            && !line.Contains("Exception", StringComparison.OrdinalIgnoreCase)
            && !line.Contains("failed", StringComparison.OrdinalIgnoreCase)
            && !line.Contains("cleanup", StringComparison.OrdinalIgnoreCase)) return;
        lock (gate) { if (output.Count < 100) output.Add(line); }
    }

    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        Process? active;
        lock (gate)
        {
            active = process;
            if (active is { HasExited: false } && stopFile is not null)
            {
                File.WriteAllText(stopFile, "stop");
                stopRequested = true;
            }
        }
        if (active is { HasExited: false })
            try { await active.WaitForExitAsync(cancellationToken); } catch (OperationCanceledException) { }
    }
}

internal static class TestLabRunEndpoint
{
    internal static void MapTestLabRuns(this WebApplication app)
    {
        if (!app.Environment.IsDevelopment()) return;
        var routes = app.MapGroup("/api/v1/internal/test-lab/runs");
        routes.MapGet("/", Status);
        routes.MapPost("/", Start);
        routes.MapPost("/{id:guid}/stop", Stop);
    }

    private static bool Allowed(HttpContext context, IConfiguration config) =>
        context.Request.IsHttps && context.Request.Host.Host == "localhost"
        && context.Connection.RemoteIpAddress is { } ip
        && IPAddress.IsLoopback(ip.IsIPv4MappedToIPv6 ? ip.MapToIPv4() : ip)
        && config.GetValue<bool>("TestLab:Enabled") && config.GetValue<bool>("TestLab:TestRuns:Enabled")
        && TrustedClientAuthentication.IsAuthorized(context, config.GetSection("TestLab:TrustedClient"));

    private static IResult Status(HttpContext context, IConfiguration config, TestLabRunManager manager) =>
        Allowed(context, config) ? Results.Ok(manager.Status()) : Results.NotFound();

    private static IResult Start(HttpContext context, IConfiguration config, TestLabRunManager manager)
    {
        if (!Allowed(context, config)) return Results.NotFound();
        var auth = context.Request.Headers.Authorization.ToString();
        if (!auth.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase)) return Results.Unauthorized();
        try { return manager.Start(auth[7..]) ? Results.Accepted(value: manager.Status()) : Results.Conflict(manager.Status()); }
        catch (Exception error) when (error is IOException or InvalidOperationException or System.ComponentModel.Win32Exception)
        { return Results.Problem("Isolated runner could not start.", statusCode: 503); }
    }

    private static IResult Stop(HttpContext context, Guid id, IConfiguration config, TestLabRunManager manager) =>
        !Allowed(context, config) ? Results.NotFound()
        : manager.Stop(id) ? Results.Accepted(value: manager.Status()) : Results.Conflict(manager.Status());
}
