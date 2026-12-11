using Microsoft.Data.SqlClient;
using SmsGateway.Infrastructure;

namespace SmsGateway.Api;

internal static class CancellationEndpoint
{
    internal static async Task<IResult> Handle(HttpContext context, long partId,
        IConfiguration configuration, CancellationToken token)
    {
        var client = configuration.GetSection("Cancellation:TrustedClient");
        if (!TrustedClientAuthentication.IsAuthorized(context, client))
            return Results.Unauthorized();
        if (partId <= 0 || !Guid.TryParseExact(context.Request.Headers["Idempotency-Key"].ToString(), "D", out var operation)
            || operation == Guid.Empty)
            return Results.BadRequest();

        var customer = client.GetValue<long>("CustomerId");
        var connection = configuration.GetConnectionString("SmsGateway");
        if (customer <= 0 || string.IsNullOrWhiteSpace(connection))
            return Results.StatusCode(503);
        try
        {
            var result = await new SqlPartCancellation(connection).CancelAsync(customer, partId, operation, token);
            return result.Outcome == PartCancellationOutcome.CannotProveUnsent
                ? Results.Conflict(new { status = "cannot_prove_unsent", result.IsReplay })
                : Results.Ok(new { status = result.Outcome.ToString(), result.IsReplay });
        }
        catch (SqlException error) when (error.Number == 51087) { return Results.NotFound(); }
        catch (SqlException error) when (error.Number == 51088) { return Results.Conflict(); }
        catch (SqlException) { return Results.StatusCode(503); }
    }
}
