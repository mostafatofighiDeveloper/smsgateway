using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;

namespace SmsGateway.Api;

internal static class TrustedClientAuthentication
{
    internal static bool IsAuthorized(HttpContext context, IConfiguration client)
    {
        var expectedHash = client["Sha256"];
        var expiresAt = client.GetValue<DateTimeOffset?>("ExpiresAt");
        var token = context.Request.Headers.Authorization.ToString();
        return context.Request.IsHttps && expiresAt > DateTimeOffset.UtcNow
            && expectedHash is not null && Regex.IsMatch(expectedHash, @"\A[a-fA-F0-9]{64}\z")
            && token.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase) && token.Length == 71
            && CryptographicOperations.FixedTimeEquals(
                SHA256.HashData(Encoding.UTF8.GetBytes(token[7..])), Convert.FromHexString(expectedHash));
    }
}
