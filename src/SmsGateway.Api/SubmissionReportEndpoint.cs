using Microsoft.Data.SqlClient;
using SmsGateway.Contracts;
using SmsGateway.Infrastructure;

namespace SmsGateway.Api;

internal static class SubmissionReportEndpoint
{
    internal static async Task<IResult> Handle(HttpContext context, long submissionId, IConfiguration configuration,
        CancellationToken token)
    {
        var client = configuration.GetSection("Reporting:TrustedClient");
        if (!TrustedClientAuthentication.IsAuthorized(context, client))
            return Results.Unauthorized();
        if (submissionId <= 0)
            return Results.BadRequest();
        var customer = client.GetValue<long>("CustomerId");
        var connection = configuration.GetConnectionString("SmsGateway");
        if (customer <= 0 || string.IsNullOrWhiteSpace(connection))
            return Results.StatusCode(503);
        try
        {
            var report = await new SqlSubmissionReport(connection).ReadAsync(customer, submissionId, token);
            return report is null ? Results.NotFound() : Results.Ok(new SubmissionReport(report.SubmissionId,
                report.TotalParts, report.DeliveredParts, report.FailedParts, report.PendingDeliveryParts, report.PublicationPending));
        }
        catch (SqlException) { return Results.StatusCode(503); }
    }
}
