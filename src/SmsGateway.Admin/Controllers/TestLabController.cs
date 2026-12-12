using System.Net.Http.Headers;
using System.Text;
using Microsoft.AspNetCore.Mvc;

namespace SmsGateway.Admin.Controllers;

[Route("Admin/TestLab")]
public sealed class TestLabController(IHttpClientFactory clients, IConfiguration configuration, IWebHostEnvironment environment) : Controller
{
    [HttpGet]
    public IActionResult Index() => IsLocalDevelopment() ? View() : NotFound();

    [HttpPost("status")]
    [ValidateAntiForgeryToken]
    [RequestSizeLimit(1024)]
    public async Task<IActionResult> Status([FromForm] string credential, CancellationToken token)
    {
        if (!IsLocalDevelopment()) return NotFound();
        if (credential is not { Length: 64 } || !credential.All(Uri.IsHexDigit)) return Unauthorized();
        if (!Uri.TryCreate(configuration["TestLab:ApiBaseUrl"], UriKind.Absolute, out var address)
            || address.Scheme != Uri.UriSchemeHttps || address.UserInfo.Length != 0
            || address.Host is not ("localhost" or "127.0.0.1" or "[::1]")) return StatusCode(503);

        using var request = new HttpRequestMessage(HttpMethod.Get,
            new Uri(address, "/api/v1/internal/test-lab/status"));
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", credential);
        using var client = clients.CreateClient("test-lab");
        try
        {
            using var response = await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, token);
            var body = await response.Content.ReadAsStringAsync(token);
            return new ContentResult { StatusCode = (int)response.StatusCode, ContentType = "application/json; charset=utf-8", Content = body };
        }
        catch (Exception error) when (!token.IsCancellationRequested && error is HttpRequestException or TaskCanceledException)
        {
            return StatusCode(503, new { error = "Central API در دسترس نیست." });
        }
    }

    [HttpPost("simulators/list")]
    [ValidateAntiForgeryToken]
    public Task<IActionResult> ListSimulators([FromForm] string credential, CancellationToken token) =>
        Forward("GET", "/api/v1/internal/test-lab/simulators", credential, null, token);

    [HttpPost("simulators/create")]
    [ValidateAntiForgeryToken]
    [RequestSizeLimit(8192)]
    public Task<IActionResult> CreateSimulator([FromForm] string credential, [FromForm] string payload, CancellationToken token) =>
        Forward("POST", "/api/v1/internal/test-lab/simulators", credential, payload, token);

    [HttpPost("simulators/{id:guid}/update")]
    [ValidateAntiForgeryToken]
    [RequestSizeLimit(8192)]
    public Task<IActionResult> UpdateSimulator(Guid id, [FromForm] string credential, [FromForm] string payload, CancellationToken token) =>
        Forward("PUT", $"/api/v1/internal/test-lab/simulators/{id}", credential, payload, token);

    [HttpPost("simulators/{id:guid}/clone")]
    [ValidateAntiForgeryToken]
    [RequestSizeLimit(2048)]
    public Task<IActionResult> CloneSimulator(Guid id, [FromForm] string credential, [FromForm] string payload, CancellationToken token) =>
        Forward("POST", $"/api/v1/internal/test-lab/simulators/{id}/clone", credential, payload, token);

    [HttpPost("simulators/{id:guid}/commands")]
    [ValidateAntiForgeryToken]
    [RequestSizeLimit(2048)]
    public Task<IActionResult> CommandSimulator(Guid id, [FromForm] string credential, [FromForm] string payload, CancellationToken token) =>
        Forward("POST", $"/api/v1/internal/test-lab/simulators/{id}/commands", credential, payload, token);

    private async Task<IActionResult> Forward(string method, string path, string credential, string? payload, CancellationToken token)
    {
        if (!IsLocalDevelopment()) return NotFound();
        if (credential is not { Length: 64 } || !credential.All(Uri.IsHexDigit)) return Unauthorized();
        if (!TryApiAddress(out var address)) return StatusCode(503);
        using var request = new HttpRequestMessage(new HttpMethod(method), new Uri(address, path));
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", credential);
        if (payload is not null) request.Content = new StringContent(payload, Encoding.UTF8, "application/json");
        using var client = clients.CreateClient("test-lab");
        try
        {
            using var response = await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, token);
            return new ContentResult
            {
                StatusCode = (int)response.StatusCode,
                ContentType = response.Content.Headers.ContentType?.ToString() ?? "application/json; charset=utf-8",
                Content = await response.Content.ReadAsStringAsync(token)
            };
        }
        catch (Exception error) when (!token.IsCancellationRequested && error is HttpRequestException or TaskCanceledException)
        { return StatusCode(503, new { error = "Central API در دسترس نیست." }); }
    }

    private bool TryApiAddress(out Uri address)
    {
        if (Uri.TryCreate(configuration["TestLab:ApiBaseUrl"], UriKind.Absolute, out address!)
            && address.Scheme == Uri.UriSchemeHttps && address.UserInfo.Length == 0
            && address.Host is "localhost" or "127.0.0.1" or "[::1]") return true;
        address = null!;
        return false;
    }

    private bool IsLocalDevelopment() => environment.IsDevelopment() && Request.IsHttps
        && Request.Host.Host.Equals("localhost", StringComparison.OrdinalIgnoreCase);

    [HttpPost("messages/submit")]
    [ValidateAntiForgeryToken]
    [RequestSizeLimit(8192)]
    public Task<IActionResult> SubmitMessage([FromForm] string credential, [FromForm] string payload, CancellationToken token) =>
        Forward("POST", "/api/v1/internal/test-lab/messages/", credential, payload, token);

    [HttpPost("messages/{id:long}/trace")]
    [ValidateAntiForgeryToken]
    [RequestSizeLimit(1024)]
    public Task<IActionResult> TraceMessage(long id, [FromForm] string credential, CancellationToken token) =>
        Forward("GET", $"/api/v1/internal/test-lab/messages/{id}", credential, null, token);

    [HttpPost("runs/status")]
    [ValidateAntiForgeryToken]
    public Task<IActionResult> TestRunStatus([FromForm] string credential, CancellationToken token) =>
        Forward("GET", "/api/v1/internal/test-lab/runs/", credential, null, token);

    [HttpPost("runs/start")]
    [ValidateAntiForgeryToken]
    public Task<IActionResult> StartTestRun([FromForm] string credential, CancellationToken token) =>
        Forward("POST", "/api/v1/internal/test-lab/runs/", credential, null, token);

    [HttpPost("runs/{id:guid}/stop")]
    [ValidateAntiForgeryToken]
    public Task<IActionResult> StopTestRun(Guid id, [FromForm] string credential, CancellationToken token) =>
        Forward("POST", $"/api/v1/internal/test-lab/runs/{id}/stop", credential, null, token);
}
