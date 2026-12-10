# Development

Requires .NET SDK 10.0.103 and PowerShell.

    dotnet build SmsGateway.slnx --configuration Release
    pwsh -File scripts/Test-Architecture.ps1
    dotnet run --project src/SmsGateway.Api

This is the initial skeleton only. API readiness intentionally returns 503; no SMS submission endpoint is implemented.

For another computer, clone the repository and switch to nextgen/bootstrap. Before work use git pull --ff-only; after a detailed Persian commit use git push. Resolve diverged history deliberately; do not force-push shared work.

Development SQL configuration is stored locally in src/SmsGateway.Api/appsettings.Development.json under ConnectionStrings:SmsGateway. This file is gitignored and must be configured separately on each computer. ASP.NET Core loads it in the Development environment. Encrypt=True; local certificate trust was explicitly authorized. Never commit credentials.

For manual EF migrations, set the process-only SMSGATEWAY_MIGRATION_CONNECTION from the ignored local configuration. Verify the catalog is SmsGatewayDB and run dotnet ef database update --project src/SmsGateway.Infrastructure. Clear the variable afterward. API startup does not apply migrations.
