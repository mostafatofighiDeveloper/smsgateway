using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Mvc;
using SmsGateway.Contracts;

namespace SmsGateway.Admin.Controllers;

[Route("refund-rules")]
public sealed class RefundRulesController(IHttpClientFactory clients, IConfiguration configuration) : Controller
{
    [HttpGet]
    public IActionResult Index() => Request.IsHttps ? View() : StatusCode(403);

    [HttpPost]
    [ValidateAntiForgeryToken]
    [RequestSizeLimit(12_000)]
    public async Task<IActionResult> Index(string credential, string? definition, bool reviews, CancellationToken token)
    {
        if (!Request.IsHttps) return StatusCode(403);
        if (credential is not { Length: 64 } || !credential.All(Uri.IsHexDigit)) return Unauthorized();
        if (!Uri.TryCreate(configuration["RefundRules:ApiBaseUrl"], UriKind.Absolute, out var address)
            || address.Scheme != "https" || address.UserInfo.Length != 0) return StatusCode(503);
        var target = new Uri(address, reviews ? "/api/v1/internal/refund-rules/reviews" : "/api/v1/internal/refund-rules");
        using var request = new HttpRequestMessage(reviews || string.IsNullOrWhiteSpace(definition)
            ? HttpMethod.Get : HttpMethod.Post, target);
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", credential);
        if (request.Method == HttpMethod.Post)
        {
            try
            {
                var input = JsonSerializer.Deserialize<RefundRuleInput>(definition!, new JsonSerializerOptions(JsonSerializerDefaults.Web));
                if (input is null) return BadRequest();
                request.Content = JsonContent.Create(input);
            }
            catch (JsonException)
            {
                ViewData["Result"] = "ساختار JSON نامعتبر است.";
                return View();
            }
        }
        using var client = clients.CreateClient("refund-rules");
        using var response = await client.SendAsync(request, token);
        ViewData["Result"] = response.IsSuccessStatusCode
            ? await response.Content.ReadAsStringAsync(token)
            : $"پاسخ API: {(int)response.StatusCode}";
        return View();
    }
}
