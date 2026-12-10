# Development

Requires .NET SDK 10.0.103 and PowerShell.

    dotnet build SmsGateway.slnx --configuration Release
    pwsh -File scripts/Test-Architecture.ps1
    dotnet run --project src/SmsGateway.Api

This is the initial skeleton only. API readiness intentionally returns 503; no SMS submission endpoint is implemented.

For another computer, clone the repository and switch to nextgen/bootstrap. Before work use git pull --ff-only; after a detailed Persian commit use git push. Resolve diverged history deliberately; do not force-push shared work.
