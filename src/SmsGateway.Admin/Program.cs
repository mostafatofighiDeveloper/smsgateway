var builder = WebApplication.CreateBuilder(args);
builder.Services.AddControllersWithViews();
var app = builder.Build();
app.MapGet("/health/live", () => Results.Ok(new { status = "alive" }));
app.MapGet("/", () => Results.Text("SMS Gateway Admin: implementation pending."));
app.Run();
