using Microsoft.AspNetCore.Mvc;
using SmsGateway.Api;
using SmsGateway.Infrastructure;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddHttpClient("test-lab-simulators", client =>
    { client.Timeout = TimeSpan.FromSeconds(2); client.MaxResponseContentBufferSize = 8192; })
    .ConfigurePrimaryHttpMessageHandler(() => new HttpClientHandler { AllowAutoRedirect = false, UseProxy = false });
builder.Services.AddSingleton<TestLabRedisProbe>();
builder.Services.AddSingleton<TestLabRunManager>();
builder.Services.AddHostedService(provider => provider.GetRequiredService<TestLabRunManager>());
builder.Services.AddDataProtection();
builder.Services.AddSingleton<SmppTestLabRunManager>();
builder.Services.AddHostedService(provider => provider.GetRequiredService<SmppTestLabRunManager>());
builder.Services.AddTx02Relay(builder.Configuration);
builder.Services.AddTx14Materializer(builder.Configuration);
builder.Services.AddTx14ByteMonitor(builder.Configuration);
builder.Services.AddDlrProcessing(builder.Configuration);
builder.Services.AddDispatchScheduling(builder.Configuration);
builder.Services.AddSettlement(builder.Configuration);
var app = builder.Build();
app.MapDlrSimulator();
app.MapGet("/health/live", () => Results.Ok(new { status = "alive" }));
app.MapGet("/api/v1/internal/test-lab/status", TestLabEndpoint.Status);
app.MapTestLabSimulatorManagement();
app.MapTestLabSmpp();
app.MapTestLabMessages();
app.MapTestLabRuns();
app.MapGet("/api/v1/submissions/{submissionId:long}", SubmissionReportEndpoint.Handle);
app.MapGet("/health/ready", () => Results.Problem(
    title: "Durable admission is not configured", statusCode: 503));
app.MapPost("/api/v1/internal/text-admissions", TextAdmissionEndpoint.Handle)
    .WithMetadata(new RequestSizeLimitAttribute(70_000));
if (builder.Configuration.GetValue<bool>("Admission:LegacyPartsEnabled"))
    app.MapPost("/api/v1/internal/admissions", AdmissionEndpoint.Handle)
        .WithMetadata(new RequestSizeLimitAttribute(160_000));
app.MapPost("/api/v1/internal/parts/{partId:long}/cancel", CancellationEndpoint.Handle);
app.MapPost("/api/v1/internal/parts/{partId:long}/refund/{action}", RefundEndpoint.Handle)
    .WithMetadata(new RequestSizeLimitAttribute(1024));
app.MapGet("/api/v1/internal/refund-rules", RefundRulesEndpoint.List);
app.MapGet("/api/v1/internal/refund-rules/reviews", RefundRulesEndpoint.Reviews);
app.MapPost("/api/v1/internal/refund-rules", RefundRulesEndpoint.Publish)
    .WithMetadata(new RequestSizeLimitAttribute(4096));
app.Run();
