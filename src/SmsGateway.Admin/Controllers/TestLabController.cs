using System.Net.Http.Headers;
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

    private bool IsLocalDevelopment() => environment.IsDevelopment() && Request.IsHttps
        && Request.Host.Host.Equals("localhost", StringComparison.OrdinalIgnoreCase);
}
