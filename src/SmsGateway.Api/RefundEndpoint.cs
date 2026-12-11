using Microsoft.Data.SqlClient;
using SmsGateway.Infrastructure;

namespace SmsGateway.Api;

internal static class RefundEndpoint
{
    internal static async Task<IResult> Handle(HttpContext context, long partId, string action, RefundInput input,
        IConfiguration configuration, CancellationToken token)
    {
        if (action is not ("request" or "approve" or "execute")) return Results.NotFound();
        var requester = configuration.GetSection("Refund:Requester");
        var approver = configuration.GetSection("Refund:Approver");
        var requesterId = requester.GetValue<Guid>("ActorId");
        var approverId = approver.GetValue<Guid>("ActorId");
        var customer = requester.GetValue<long>("CustomerId");
        var connection = configuration.GetConnectionString("SmsGateway");
        if (requesterId == Guid.Empty || approverId == Guid.Empty || requesterId == approverId
            || string.Equals(requester["Sha256"], approver["Sha256"], StringComparison.OrdinalIgnoreCase)
            || customer <= 0 || customer != approver.GetValue<long>("CustomerId") || string.IsNullOrWhiteSpace(connection))
            return Results.NotFound();
        if (!TrustedClientAuthentication.IsAuthorized(context, action == "approve" ? approver : requester))
            return Results.Unauthorized();
        if (partId <= 0 || input.AmountMinor <= 0 || string.IsNullOrEmpty(input.Reason) || input.Reason.Length > 64
            || input.Reason.Any(c => c is < '!' or > '~')
            || !Guid.TryParseExact(context.Request.Headers["Idempotency-Key"].ToString(), "D", out var operation)
            || operation == Guid.Empty)
            return Results.BadRequest();
        var refund = new SqlPartRefund(connection);
        try
        {
            if (action == "execute")
            {
                var posted = await refund.RefundAsync(customer, partId, operation, input.AmountMinor, input.Reason, token);
                return Results.Ok(new { posted });
            }
            await refund.RecordDecisionAsync(customer, partId, operation, input.AmountMinor, input.Reason,
                action == "approve" ? approverId : requesterId, action == "approve", token);
            return Results.NoContent();
        }
        catch (SqlException error) when (error.Number == 51087) { return Results.NotFound(); }
        catch (SqlException error) when (error.Number is 51088 or 51094 or 51095 or 51096)
        {
            return Results.Conflict(new { code = error.Number });
        }
        catch (SqlException) { return Results.StatusCode(503); }
    }

    internal sealed record RefundInput(long AmountMinor, string Reason);
}
