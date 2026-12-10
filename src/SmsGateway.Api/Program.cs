using Microsoft.AspNetCore.Mvc;
using SmsGateway.Api;

var builder = WebApplication.CreateBuilder(args);
var app = builder.Build();
app.MapGet("/health/live", () => Results.Ok(new { status = "alive" }));
app.MapGet("/health/ready", () => Results.Problem(
    title: "Durable admission is not configured", statusCode: 503));
app.MapPost("/api/v1/internal/admissions", AdmissionEndpoint.Handle)
    .WithMetadata(new RequestSizeLimitAttribute(160_000));
app.Run();
