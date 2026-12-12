using System.Data;
using System.Net;
using System.Security.Cryptography;
using System.Text.RegularExpressions;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Data.SqlClient;
using SmsGateway.Infrastructure;

namespace SmsGateway.Api;

internal static class TestLabSmppEndpoint
{
    private static readonly Regex NamePattern = new(@"\A[A-Za-z0-9][A-Za-z0-9._ -]{0,63}\z", RegexOptions.CultureInvariant);
    private static readonly Regex SystemIdPattern = new(@"\A[A-Za-z0-9._-]{1,64}\z", RegexOptions.CultureInvariant);

    internal static void MapTestLabSmpp(this WebApplication app)
    {
        var routes = app.MapGroup("/api/v1/internal/test-lab/smpp");
        routes.MapGet("/channels", List);
        routes.MapPost("/channels", Create).WithMetadata(new RequestSizeLimitAttribute(4096));
        routes.MapPut("/channels/{id:guid}", Update).WithMetadata(new RequestSizeLimitAttribute(4096));
        routes.MapPost("/channels/{id:guid}/clone", Clone).WithMetadata(new RequestSizeLimitAttribute(1024));
        routes.MapPost("/channels/{id:guid}/disable", Disable).WithMetadata(new RequestSizeLimitAttribute(1024));
        routes.MapPost("/channels/{id:guid}/runs", StartRun).WithMetadata(new RequestSizeLimitAttribute(3 * 1024 * 1024));
        routes.MapPost("/channels/{id:guid}/runs/{runId:guid}/drain", DrainRun).WithMetadata(new RequestSizeLimitAttribute(1024));
        routes.MapGet("/runs/{id:guid}", Status);
        routes.MapGet("/runs/{id:guid}/trace", Trace);
    }

    private static async Task<IResult> List(HttpContext context, IConfiguration config, CancellationToken token)
    {
        if (!Authorized(context, config)) return Results.NotFound();
        var store = Store(config);
        if (store is null) return Results.StatusCode(503);
        try { return Results.Ok((await store.ListAsync(token)).Select(ToView)); }
        catch (SqlException) { return Results.StatusCode(503); }
    }

    private static async Task<IResult> Create(HttpContext context, SmppChannelInput input, IConfiguration config,
        IDataProtectionProvider protection, CancellationToken token)
    {
        if (!Authorized(context, config)) return Results.NotFound();
        if (!Validate(input, config, out var host, out var error)) return Results.BadRequest(new { error });
        var store = Store(config);
        if (store is null) return Results.StatusCode(503);
        try
        {
            var protector = protection.CreateProtector("SmsGateway.TestLab.SmppChannelPassword.v1");
            var channel = await store.CreateAsync(Guid.NewGuid(), input.Name, host, input.Port, input.SystemId,
                protector.Protect(input.Password), input.Tps, Actor(config), token);
            return Results.Json(ToView(channel), statusCode: 201);
        }
        catch (SqlException sql) when (sql.Number is 2601 or 2627)
        { return Results.Conflict(new { error = "نام کانال از قبل استفاده شده است." }); }
        catch (SqlException) { return Results.StatusCode(503); }
    }

    private static async Task<IResult> Update(HttpContext context, Guid id, SmppChannelUpdate request,
        IConfiguration config, IDataProtectionProvider protection, CancellationToken token)
    {
        if (!Authorized(context, config)) return Results.NotFound();
        if (request.ExpectedVersion <= 0) return Results.BadRequest(new { error = "نسخهٔ مورد انتظار نامعتبر است." });
        if (!Validate(request.Input, config, out var host, out var error, allowEmptyPassword: true))
            return Results.BadRequest(new { error });
        var store = Store(config);
        if (store is null) return Results.StatusCode(503);
        try
        {
            var protectedPassword = string.IsNullOrEmpty(request.Input.Password) ? null
                : protection.CreateProtector("SmsGateway.TestLab.SmppChannelPassword.v1").Protect(request.Input.Password);
            var channel = await store.UpdateAsync(id, request.ExpectedVersion, request.Input.Name, host,
                request.Input.Port, request.Input.SystemId, protectedPassword, request.Input.Tps, true, Actor(config), token);
            return Results.Ok(ToView(channel));
        }
        catch (SmppTestChannelNotFoundException) { return Results.NotFound(); }
        catch (SmppTestChannelVersionConflictException conflict) { return Results.Conflict(new { currentVersion = conflict.CurrentVersion }); }
        catch (SqlException sql) when (sql.Number is 2601 or 2627)
        { return Results.Conflict(new { error = "نام کانال از قبل استفاده شده است." }); }
        catch (SqlException) { return Results.StatusCode(503); }
    }

    private static async Task<IResult> Clone(HttpContext context, Guid id, SmppChannelClone request,
        IConfiguration config, CancellationToken token)
    {
        if (!Authorized(context, config)) return Results.NotFound();
        var cloneName = request.Name ?? "";
        if (request.ExpectedVersion <= 0 || !NamePattern.IsMatch(cloneName))
            return Results.BadRequest(new { error = "نام یا نسخهٔ Clone نامعتبر است." });
        var store = Store(config);
        if (store is null) return Results.StatusCode(503);
        try
        {
            var clone = await store.CloneAsync(id, request.ExpectedVersion, Guid.NewGuid(), cloneName, Actor(config), token);
            return Results.Json(ToView(clone), statusCode: 201);
        }
        catch (SmppTestChannelNotFoundException) { return Results.NotFound(); }
        catch (SmppTestChannelVersionConflictException conflict) { return Results.Conflict(new { currentVersion = conflict.CurrentVersion }); }
        catch (SqlException sql) when (sql.Number is 2601 or 2627)
        { return Results.Conflict(new { error = "نام کانال از قبل استفاده شده است." }); }
        catch (SqlException) { return Results.StatusCode(503); }
    }

    private static async Task<IResult> Disable(HttpContext context, Guid id, SmppChannelCommand request,
        IConfiguration config, CancellationToken token)
    {
        if (!Authorized(context, config)) return Results.NotFound();
        if (request.ExpectedVersion <= 0) return Results.BadRequest(new { error = "نسخهٔ مورد انتظار نامعتبر است." });
        var store = Store(config);
        if (store is null) return Results.StatusCode(503);
        try
        {
            var channel = await store.GetAsync(id, token);
            if (channel is null) return Results.NotFound();
            var disabled = await store.UpdateAsync(id, request.ExpectedVersion, channel.Name, channel.Host, channel.Port,
                channel.SystemId, null, channel.Tps, false, Actor(config), token);
            return Results.Ok(ToView(disabled));
        }
        catch (SmppTestChannelNotFoundException) { return Results.NotFound(); }
        catch (SmppTestChannelVersionConflictException conflict) { return Results.Conflict(new { currentVersion = conflict.CurrentVersion }); }
        catch (SqlException) { return Results.StatusCode(503); }
    }

    private static async Task<IResult> StartRun(HttpContext context, Guid id, IConfiguration config,
        SmppTestLabRunManager manager, CancellationToken token)
    {
        if (!Authorized(context, config)) return Results.NotFound();
        var form = await context.Request.ReadFormAsync(token);
        var upload = form.Files.GetFile("workbook");
        var text = form["text"].ToString();
        var expectedVersion = int.TryParse(form["expectedVersion"], out var parsedVersion) ? parsedVersion : 0;
        if (upload is null || upload.Length is <= 0 or > 2 * 1024 * 1024 || expectedVersion <= 0
            || text.Length is < 1 or > 120 || text.Any(character => character is < ' ' or > '~'))
            return Results.BadRequest(new { error = "فایل XLSX تا ۲ مگابایت، نسخه و متن ASCII مصنوعی ۱ تا ۱۲۰ نویسه لازم است." });

        var store = Store(config);
        if (store is null) return Results.StatusCode(503);
        var channel = await store.GetAsync(id, token);
        if (channel is null) return Results.NotFound();
        if (channel.Version != expectedVersion) return Results.Conflict(new { currentVersion = channel.Version });
        if (!channel.IsEnabled) return Results.Conflict(new { error = "کانال غیرفعال است." });
        if (!AllowedEndpoint(channel.Host, channel.Port, config)) return Results.Forbid();
        try
        {
            using (var stream = upload.OpenReadStream())
                _ = XlsxMobileNumberReader.ReadFirst(stream, 10);
        }
        catch (InvalidDataException error) { return Results.BadRequest(new { error = error.Message }); }

        var directory = Path.Combine(Path.GetTempPath(), "smsgateway-smpp-testlab");
        Directory.CreateDirectory(directory);
        var workbookPath = Path.Combine(directory, Guid.NewGuid().ToString("N") + ".xlsx");
        try
        {
            await using (var output = new FileStream(workbookPath, FileMode.CreateNew, FileAccess.Write, FileShare.None))
                await upload.CopyToAsync(output, token);
            if (new FileInfo(workbookPath).Length > 2 * 1024 * 1024)
                throw new InvalidDataException("Workbook exceeds the 2 MiB limit.");
            var run = manager.Start(channel, workbookPath, text);
            return Results.Accepted($"/api/v1/internal/test-lab/smpp/runs/{run:D}", new { runId = run, state = "STARTING", admittedCount = 10 });
        }
        catch (Exception error) when (error is IOException or InvalidOperationException or System.ComponentModel.Win32Exception
            or System.Security.Cryptography.CryptographicException or SqlException)
        {
            try { File.Delete(workbookPath); } catch (IOException) { }
            return Results.Problem("SMPP Test Lab run could not start.", statusCode: 503);
        }
    }

    private static async Task<IResult> DrainRun(HttpContext context, Guid id, Guid runId, SmppChannelCommand request,
        IConfiguration config, SmppTestLabRunManager manager, CancellationToken token)
    {
        if (!Authorized(context, config)) return Results.NotFound();
        if (request.ExpectedVersion <= 0) return Results.BadRequest(new { error = "نسخهٔ مورد انتظار نامعتبر است." });
        var bindMode = request.BindMode?.Trim().ToLowerInvariant() switch
        {
            null or "" or "receiver" => "receiver",
            "transceiver" => "transceiver",
            _ => null
        };
        if (bindMode is null) return Results.BadRequest(new { error = "Bind mode must be receiver or transceiver." });
        var store = Store(config);
        if (store is null) return Results.StatusCode(503);
        var channel = await store.GetAsync(id, token);
        if (channel is null) return Results.NotFound();
        if (channel.Version != request.ExpectedVersion) return Results.Conflict(new { currentVersion = channel.Version });
        if (!AllowedEndpoint(channel.Host, channel.Port, config)) return Results.Forbid();

        var connection = config.GetConnectionString("SmsGateway");
        if (string.IsNullOrWhiteSpace(connection)) return Results.StatusCode(503);
        try
        {
            await using var db = new SqlConnection(connection);
            await db.OpenAsync(token);
            await using var query = new SqlCommand("""
                SELECT r.ChannelId,
                    (SELECT COUNT(*) FROM operations.SmppPilotMessages m
                     WHERE m.RunId=r.RunId AND m.SubmitStatus=0 AND m.DlrState IS NULL)
                FROM operations.SmppPilotRuns r WHERE r.RunId=@run AND r.Expected BETWEEN 1 AND 10000;
                """, db);
            query.Parameters.Add("@run", SqlDbType.UniqueIdentifier).Value = runId;
            await using var row = await query.ExecuteReaderAsync(token);
            if (!await row.ReadAsync(token)) return Results.NotFound();
            var runChannel = row.IsDBNull(0) ? (Guid?)null : row.GetGuid(0);
            var pending = row.GetInt32(1);
            if (runChannel is not null && runChannel != channel.ChannelId)
                return Results.Conflict(new { error = "این Run به کانال انتخاب‌شده تعلق ندارد." });
            if (pending == 0) return Results.Conflict(new { error = "برای این Run پیام پذیرفته‌شدهٔ منتظر DLR وجود ندارد." });
            await row.DisposeAsync();

            var started = manager.StartDlrDrain(channel, runId, bindMode);
            return Results.Accepted($"/api/v1/internal/test-lab/smpp/runs/{started:D}",
                new { runId = started, state = "STARTING", receiveOnly = true, bindMode, pendingDlr = pending });
        }
        catch (InvalidOperationException)
        { return Results.Conflict(new { error = "اجرای دیگری در Test Lab فعال است." }); }
        catch (Exception error) when (error is IOException or System.ComponentModel.Win32Exception
            or System.Security.Cryptography.CryptographicException or SqlException)
        { return Results.StatusCode(503); }
    }

    private static async Task<IResult> Status(HttpContext context, Guid id, IConfiguration config,
        SmppTestLabRunManager manager, CancellationToken token)
    {
        if (!Authorized(context, config)) return Results.NotFound();
        var connection = config.GetConnectionString("SmsGateway");
        if (string.IsNullOrWhiteSpace(connection)) return Results.StatusCode(503);
        try
        {
            await using var db = new SqlConnection(connection);
            await db.OpenAsync(token);
            await using var command = new SqlCommand("""
                SELECT r.Expected,r.TargetTps,r.ChannelId,r.ChannelVersion,r.DlrQueueName,r.DlrReceived,r.DlrStored,r.DlrLastPolledAt,
                  r.DlrBindMode,r.DlrBindResponseCommand,r.DlrBindStatus,r.DlrEnquireSent,r.DlrEnquireResponses,
                  r.DlrDrainDurationMs,r.DlrDrainEndReason,
                  (SELECT COUNT(*) FROM operations.SmppPilotMessages m WHERE m.RunId=r.RunId),
                  (SELECT COUNT(*) FROM operations.SmppPilotMessages m WHERE m.RunId=r.RunId AND m.JournalConfirmedAt IS NOT NULL),
                  (SELECT COUNT(*) FROM operations.SmppPilotMessages m WHERE m.RunId=r.RunId AND m.SubmitStatus=0),
                  (SELECT COUNT(*) FROM operations.SmppPilotMessages m WHERE m.RunId=r.RunId AND m.SubmitStatus IS NOT NULL AND m.SubmitStatus<>0),
                  (SELECT COUNT(*) FROM operations.SmppPilotReceipts p WHERE p.RunId=r.RunId),
                  (SELECT COUNT(*) FROM operations.SmppPilotMessages m WHERE m.RunId=r.RunId AND m.DlrState='DELIVRD'),
                  (SELECT COUNT(*) FROM operations.SmppPilotMessages m WHERE m.RunId=r.RunId AND m.SubmitStatus=0 AND m.DlrState IS NULL)
                FROM operations.SmppPilotRuns r WHERE r.RunId=@run;
                """, db);
            command.Parameters.Add("@run", SqlDbType.UniqueIdentifier).Value = id;
            await using var row = await command.ExecuteReaderAsync(token);
            if (!await row.ReadAsync(token))
            {
                var process = manager.Status(id);
                return process is null ? Results.NotFound() : Results.Accepted(value: process);
            }
            var processState = manager.Status(id);
            return Results.Ok(new
            {
                process = processState,
                runId = id,
                expected = row.GetInt32(0), targetTps = row.GetInt32(1),
                channelId = row.IsDBNull(2) ? (Guid?)null : row.GetGuid(2),
                channelVersion = row.IsDBNull(3) ? (int?)null : row.GetInt32(3),
                queueName = row.IsDBNull(4) ? null : row.GetString(4),
                dlrReceived = row.IsDBNull(5) ? 0 : row.GetInt32(5),
                dlrStored = row.IsDBNull(6) ? 0 : row.GetInt32(6),
                lastDlrPollAtUtc = row.IsDBNull(7) ? (DateTime?)null : row.GetDateTime(7),
                dlrBindMode = row.IsDBNull(8) ? null : row.GetString(8),
                dlrBindResponseCommand = row.IsDBNull(9) ? (long?)null : row.GetInt64(9),
                dlrBindStatus = row.IsDBNull(10) ? (long?)null : row.GetInt64(10),
                dlrEnquireSent = row.IsDBNull(11) ? 0 : row.GetInt32(11),
                dlrEnquireResponses = row.IsDBNull(12) ? 0 : row.GetInt32(12),
                dlrDrainDurationMs = row.IsDBNull(13) ? (long?)null : row.GetInt64(13),
                dlrDrainEndReason = row.IsDBNull(14) ? null : row.GetString(14),
                admitted = row.GetInt32(15), streamConfirmed = row.GetInt32(16), accepted = row.GetInt32(17),
                rejected = row.GetInt32(18), receipts = row.GetInt32(19), delivered = row.GetInt32(20), pendingDlr = row.GetInt32(21)
            });
        }
        catch (SqlException)
        {
            var process = manager.Status(id);
            return process is null ? Results.StatusCode(503)
                : Results.Ok(new { process, dataAvailable = false, errorCode = "SQL_RUN_TRACE_UNAVAILABLE" });
        }
    }

    private static async Task<IResult> Trace(HttpContext context, Guid id, IConfiguration config, CancellationToken token)
    {
        if (!Authorized(context, config)) return Results.NotFound();
        var connection = config.GetConnectionString("SmsGateway");
        if (string.IsNullOrWhiteSpace(connection)) return Results.StatusCode(503);
        try
        {
            await using var db = new SqlConnection(connection);
            await db.OpenAsync(token);
            await using var command = new SqlCommand("""
                SELECT Ordinal,SubmitStatus,ProviderMessageId,DlrState,JournalConfirmedAt,IntentAt,SubmitRecordedAt
                FROM operations.SmppPilotMessages WHERE RunId=@run ORDER BY Ordinal;
                """, db);
            command.Parameters.Add("@run", SqlDbType.UniqueIdentifier).Value = id;
            await using var rows = await command.ExecuteReaderAsync(token);
            var trace = new List<object>();
            while (await rows.ReadAsync(token))
                trace.Add(new { ordinal = rows.GetInt32(0), submitStatus = rows.IsDBNull(1) ? (long?)null : rows.GetInt64(1),
                    providerMessageId = rows.IsDBNull(2) ? null : rows.GetString(2), dlrState = rows.IsDBNull(3) ? null : rows.GetString(3),
                    streamConfirmedAtUtc = rows.IsDBNull(4) ? (DateTime?)null : rows.GetDateTime(4),
                    sendIntentAtUtc = rows.IsDBNull(5) ? (DateTime?)null : rows.GetDateTime(5),
                    submitRecordedAtUtc = rows.IsDBNull(6) ? (DateTime?)null : rows.GetDateTime(6) });
            return trace.Count == 0 ? Results.NotFound() : Results.Ok(new { runId = id, messages = trace });
        }
        catch (SqlException) { return Results.StatusCode(503); }
    }

    private static bool Authorized(HttpContext context, IConfiguration config) =>
        context.Request.IsHttps && context.Request.Host.Host.Equals("localhost", StringComparison.OrdinalIgnoreCase)
        && context.Connection.RemoteIpAddress is { } address
        && IPAddress.IsLoopback(address.IsIPv4MappedToIPv6 ? address.MapToIPv4() : address)
        && context.RequestServices.GetRequiredService<IHostEnvironment>().IsDevelopment()
        && config.GetValue<bool>("TestLab:Enabled") && config.GetValue<bool>("TestLab:Smpp:Enabled")
        && TrustedClientAuthentication.IsAuthorized(context, config.GetSection("TestLab:TrustedClient"));

    private static SqlSmppTestChannelStore? Store(IConfiguration config)
    {
        var connection = config.GetConnectionString("SmsGateway");
        return string.IsNullOrWhiteSpace(connection) ? null : new SqlSmppTestChannelStore(connection);
    }

    private static bool Validate(SmppChannelInput input, IConfiguration config, out string host, out string? error,
        bool allowEmptyPassword = false)
    {
        host = "";
        error = null;
        if (input is null || !NamePattern.IsMatch(input.Name ?? "") || !SystemIdPattern.IsMatch(input.SystemId ?? "")
            || input.Port is < 1 or > 65535 || input.Tps is < 1 or > 2000
            || (!allowEmptyPassword && string.IsNullOrEmpty(input.Password))
            || input.Password?.Length > 256 || !IPAddress.TryParse(input.Host, out var address))
        { error = "نام، شناسه، رمز، آدرس IP عددی، پورت یا TPS نامعتبر است."; return false; }
        host = address.ToString();
        if (!AllowedEndpoint(host, input.Port, config))
        { error = "این مقصد در allowlist شبیه‌سازهای SMPP محلی نیست."; return false; }
        return true;
    }

    private static bool AllowedEndpoint(string host, int port, IConfiguration config)
    {
        if (!IPAddress.TryParse(host, out var address)) return false;
        var endpoint = new IPEndPoint(address, port).ToString();
        var allowed = config.GetSection("TestLab:Smpp:AllowedEndpoints").Get<string[]>() ?? [];
        return allowed.Contains(endpoint, StringComparer.OrdinalIgnoreCase);
    }

    private static string Actor(IConfiguration config)
    {
        var value = config["TestLab:TrustedClient:Actor"];
        return value is { Length: > 0 and <= 128 } ? value : "local-smpp-test-lab";
    }

    private static object ToView(SmppTestChannelRecord channel) => new
    {
        channel.ChannelId, channel.Version, channel.Name, channel.Host, channel.Port, channel.SystemId,
        channel.Tps, channel.IsEnabled, passwordConfigured = true, channel.RecordedAtUtc
    };

    private sealed record SmppChannelInput(string Name, string Host, int Port, string SystemId, string Password, int Tps);
    private sealed record SmppChannelUpdate(int ExpectedVersion, SmppChannelInput Input);
    private sealed record SmppChannelClone(int ExpectedVersion, string Name);
    private sealed record SmppChannelCommand(int ExpectedVersion, string? BindMode = null);
}
