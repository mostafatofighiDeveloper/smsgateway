using Microsoft.AspNetCore.Mvc;
using SmsGateway.Api;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddTx02Relay(builder.Configuration);
builder.Services.AddDlrProcessing(builder.Configuration);
var app = builder.Build();
app.MapDlrSimulator();
app.MapGet("/health/live", () => Results.Ok(new { status = "alive" }));
app.MapGet("/health/ready", () => Results.Problem(
    title: "Durable admission is not configured", statusCode: 503));
app.MapPost("/api/v1/internal/admissions", AdmissionEndpoint.Handle)
    .WithMetadata(new RequestSizeLimitAttribute(160_000));
app.MapPost("/api/v1/internal/parts/{partId:long}/cancel", CancellationEndpoint.Handle);
app.Run();
