using System.Diagnostics;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.Data.SqlClient;
using SmsGateway.Infrastructure;

namespace SmsGateway.Api;

internal sealed class SmppTestLabRunManager : IHostedService
{
    private readonly object gate = new();
    private readonly string root;
    private readonly IConfiguration configuration;
    private readonly IDataProtector protector;
    private Process? process;
    private Guid runId;
    private string? workbookPath;
    private DateTimeOffset startedAt;
    private readonly List<string> output = [];

    public SmppTestLabRunManager(IHostEnvironment environment, IConfiguration configuration, IDataProtectionProvider protection)
    {
        root = Path.GetFullPath(Path.Combine(environment.ContentRootPath, "..", ".."));
        this.configuration = configuration;
        protector = protection.CreateProtector("SmsGateway.TestLab.SmppChannelPassword.v1");
    }

    public Guid Start(SmppTestChannelRecord channel, string workbook, string text)
        => StartProcess(channel, workbook, text, null);

    public Guid StartDlrDrain(SmppTestChannelRecord channel, Guid existingRunId, string bindMode)
        => StartProcess(channel, null, null, existingRunId, bindMode);

    private Guid StartProcess(SmppTestChannelRecord channel, string? workbook, string? text, Guid? drainRunId,
        string bindMode = "transceiver")
    {
        lock (gate)
        {
            if (process is { HasExited: false }) throw new InvalidOperationException("A Test Lab SMPP run is already active.");
            var script = Path.Combine(root, "scripts", "Test-SmppPilot.ps1");
            if (!File.Exists(script)) throw new InvalidOperationException("SMPP Test Lab runner script is missing.");
            var connectionString = configuration.GetConnectionString("SmsGateway")
                ?? throw new InvalidOperationException("Development SQL connection is not configured.");
            var sql = new SqlConnectionStringBuilder(connectionString);
            if (!sql.DataSource.Equals(@".\MainServer", StringComparison.OrdinalIgnoreCase)
                || !sql.InitialCatalog.Equals("SmsGatewayDB", StringComparison.OrdinalIgnoreCase))
                throw new InvalidOperationException("SMPP Test Lab runner is restricted to local development SmsGatewayDB.");

            var id = drainRunId ?? Guid.NewGuid();
            var start = new ProcessStartInfo("pwsh")
            {
                WorkingDirectory = root,
                UseShellExecute = false,
                CreateNoWindow = true,
                RedirectStandardOutput = true,
                RedirectStandardError = true
            };
            start.ArgumentList.Add("-NoProfile");
            start.ArgumentList.Add("-File");
            start.ArgumentList.Add(script);
            if (drainRunId is { } existingRun)
            {
                start.ArgumentList.Add("-DrainRunId");
                start.ArgumentList.Add(existingRun.ToString("D"));
            }
            else
            {
                start.ArgumentList.Add("-WorkbookPath");
                start.ArgumentList.Add(workbook ?? throw new InvalidOperationException("SMPP workbook is required."));
                start.ArgumentList.Add("-Count");
                start.ArgumentList.Add("10");
            }
            start.Environment.Clear();
            foreach (var key in new[] { "SystemRoot", "WINDIR", "PATH", "PATHEXT", "COMSPEC", "TEMP", "TMP", "USERPROFILE",
                "LOCALAPPDATA", "APPDATA", "ProgramFiles", "ProgramFiles(x86)", "DOTNET_ROOT", "DOTNET_MULTILEVEL_LOOKUP", "NUGET_PACKAGES", "PSModulePath" })
            {
                var value = Environment.GetEnvironmentVariable(key);
                if (!string.IsNullOrEmpty(value)) start.Environment[key] = value;
            }
            start.Environment["ASPNETCORE_ENVIRONMENT"] = "Development";
            start.Environment["SMPP_PILOT_SQL"] = connectionString;
            start.Environment["SMPP_PILOT_USER"] = channel.SystemId;
            start.Environment["SMPP_PILOT_PASSWORD"] = protector.Unprotect(channel.ProtectedPassword);
            if (drainRunId is null) start.Environment["SMPP_PILOT_RUN_ID"] = id.ToString("D");
            start.Environment["SMPP_PILOT_HOST"] = channel.Host;
            start.Environment["SMPP_PILOT_PORT"] = channel.Port.ToString(System.Globalization.CultureInfo.InvariantCulture);
            start.Environment["SMPP_PILOT_TPS"] = channel.Tps.ToString(System.Globalization.CultureInfo.InvariantCulture);
            start.Environment["SMPP_PILOT_BIND_MODE"] = bindMode;
            if (text is not null) start.Environment["SMPP_PILOT_TEXT"] = text;
            start.Environment["SMPP_PILOT_CHANNEL_ID"] = channel.ChannelId.ToString("D");
            start.Environment["SMPP_PILOT_CHANNEL_VERSION"] = channel.Version.ToString(System.Globalization.CultureInfo.InvariantCulture);

            var next = new Process { StartInfo = start, EnableRaisingEvents = true };
            next.OutputDataReceived += (_, eventArgs) => Record(eventArgs.Data);
            next.ErrorDataReceived += (_, eventArgs) => Record(eventArgs.Data);
            next.Exited += (_, _) => DeleteWorkbook(workbook);
            try
            {
                if (!next.Start()) throw new InvalidOperationException("SMPP Test Lab runner did not start.");
            }
            catch
            {
                next.Dispose();
                throw;
            }
            process?.Dispose();
            process = next;
            runId = id;
            workbookPath = workbook;
            startedAt = DateTimeOffset.UtcNow;
            output.Clear();
            next.BeginOutputReadLine();
            next.BeginErrorReadLine();
            return id;
        }
    }

    public object? Status(Guid id)
    {
        lock (gate)
        {
            if (id != runId || process is null) return null;
            var exited = process.HasExited;
            var state = exited ? process.ExitCode == 0 ? "COMPLETED" : "FAILED" : "RUNNING";
            return new { runId, state, startedAtUtc = startedAt, exitCode = exited ? process.ExitCode : (int?)null,
                milestones = output.ToArray(), workbookRetained = !exited && workbookPath is not null };
        }
    }

    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        Process? active;
        string? workbook;
        lock (gate) (active, workbook) = (process, workbookPath);
        if (active is { HasExited: false })
        {
            try { await active.WaitForExitAsync(cancellationToken); }
            catch (OperationCanceledException) { }
        }
        if (active?.HasExited == true) DeleteWorkbook(workbook);
    }

    private void Record(string? line)
    {
        if (string.IsNullOrEmpty(line) || line.Length > 4096) return;
        var safeLine = line;
        if (line.StartsWith("Unhandled exception.", StringComparison.Ordinal))
        {
            var detail = line["Unhandled exception.".Length..].Trim();
            var type = detail.Split(':', 2)[0].Trim();
            safeLine = "RUNNER_ERROR: " + (type.Length is > 0 and <= 128 ? type : "UnhandledException");
        }
        else if (!line.StartsWith("PILOT_", StringComparison.Ordinal)) return;
        lock (gate) if (output.Count < 50) output.Add(safeLine);
    }

    private static void DeleteWorkbook(string? path)
    {
        if (path is null) return;
        try { File.Delete(path); } catch (IOException) { } catch (UnauthorizedAccessException) { }
    }
}
