using Microsoft.Data.SqlClient;
using SmsGateway.Contracts;
using SmsGateway.Infrastructure;

namespace SmsGateway.Api;

internal static class RefundRulesEndpoint
{
    internal static async Task<IResult> List(HttpContext context, IConfiguration config, CancellationToken token)
    {
        if (!Authorized(context, config, out var customer, out _, out var rules)) return Results.Unauthorized();
        return Results.Text(await rules.ListAsync(customer, token), "application/json");
    }

    internal static async Task<IResult> Reviews(HttpContext context, IConfiguration config, CancellationToken token)
    {
        if (!Authorized(context, config, out var customer, out _, out var rules)) return Results.Unauthorized();
        return Results.Text(await rules.ListAsync(customer, token, reviews: true), "application/json");
    }

    internal static async Task<IResult> Publish(HttpContext context, RefundRuleInput input, IConfiguration config, CancellationToken token)
    {
        if (!Authorized(context, config, out var customer, out var actor, out var rules)) return Results.Unauthorized();
        static bool Key(string? value, int max) => value is { Length: > 0 } && value.Length <= max
            && value.All(c => c is >= '!' and <= '~');
        if (input.PolicyVersionId <= 0 || input.TariffId <= 0 || !Key(input.ProviderAccount, 128)
            || !Key(input.MessageType, 32) || !Key(input.ReasonCode, 64) || input.MaxMinorPerPart <= 0
            || input.RefundBasisPoints is < 1 or > 10000 || input.ValidUntil <= input.ValidFrom
            || input.ContractEvidence?.Length > 300) return Results.BadRequest();
        if (!input.IsSynthetic && (!config.GetValue<bool>("RefundRules:ProductionEnabled")
            || string.IsNullOrWhiteSpace(input.ContractEvidence))) return Results.Conflict();
        try
        {
            var id = await rules.PublishAsync(customer, actor, input.PolicyVersionId, input.ProviderAccount, input.MessageType,
                input.TariffId, input.ReasonCode, input.RefundBasisPoints, input.MaxMinorPerPart,
                input.ValidFrom.UtcDateTime, input.ValidUntil.UtcDateTime, input.IsSynthetic, input.ContractEvidence, token);
            return Results.Json(new { id }, statusCode: 201);
        }
        catch (SqlException error) when (error.Number is 2601 or 2627 or 547) { return Results.Conflict(); }
    }

    private static bool Authorized(HttpContext context, IConfiguration config, out long customer, out Guid actor, out SqlRefundRules rules)
    {
        var client = config.GetSection("RefundRules:Publisher");
        customer = client.GetValue<long>("CustomerId");
        actor = client.GetValue<Guid>("ActorId");
        var connection = config.GetConnectionString("SmsGateway");
        rules = new SqlRefundRules(connection ?? "");
        return customer > 0 && actor != Guid.Empty && !string.IsNullOrWhiteSpace(connection)
            && TrustedClientAuthentication.IsAuthorized(context, client);
    }
}
