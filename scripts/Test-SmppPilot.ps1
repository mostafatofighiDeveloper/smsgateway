#requires -Version 7.4
param([string]$DrainRunId, [string]$WorkbookPath, [int]$Count = 10000, [switch]$Preflight)
$ErrorActionPreference = 'Stop'
if (!$Preflight -and !$env:SMPP_PILOT_USER -or !$Preflight -and !$env:SMPP_PILOT_PASSWORD) { throw 'Set SMPP_PILOT_USER and SMPP_PILOT_PASSWORD in this shell.' }
$repo = Split-Path $PSScriptRoot -Parent
$scope = [guid]::NewGuid().ToString('N')
$container = "smpp-pilot-rabbit-$scope"
$old = @{}
foreach ($key in 'SMPP_PILOT_SQL','SMPP_PILOT_RABBIT_USER','SMPP_PILOT_RABBIT_PASSWORD','SMPP_PILOT_COUNT','SMPP_PILOT_WORKBOOK_PATH','SMPP_PILOT_RUN_ID') { $old[$key] = [Environment]::GetEnvironmentVariable($key) }
try {
    if (!$env:SMPP_PILOT_SQL) {
        $env:SMPP_PILOT_SQL = (Get-Content "$repo/src/SmsGateway.Api/appsettings.Development.json" -Raw | ConvertFrom-Json).ConnectionStrings.SmsGateway
    }
    Write-Output 'PILOT_SQL_CONFIGURATION=READY'
    if ($WorkbookPath) {
        if ($DrainRunId) { throw 'Workbook send mode cannot be combined with DLR drain mode.' }
        $resolvedWorkbook = (Resolve-Path -LiteralPath $WorkbookPath).Path
        if ([IO.Path]::GetExtension($resolvedWorkbook) -ne '.xlsx') { throw 'Only .xlsx workbooks are supported.' }
        $env:SMPP_PILOT_COUNT = '10'
        $env:SMPP_PILOT_WORKBOOK_PATH = $resolvedWorkbook
    } elseif (!$DrainRunId) {
        $env:SMPP_PILOT_COUNT = [string]$Count
    }
    $env:SMPP_PILOT_RABBIT_USER = "smpp-pilot-$scope"
    $env:SMPP_PILOT_RABBIT_PASSWORD = [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32))
    Write-Output 'PILOT_RABBIT_STARTING=ISOLATED'
    foreach ($port in 15552,15673) {
        $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback,$port)
        try { $listener.Start() } finally { $listener.Stop() }
    }
    docker run -d --name $container -p 127.0.0.1:15552:5552 -p 127.0.0.1:15673:5672 -e RABBITMQ_DEFAULT_USER=$env:SMPP_PILOT_RABBIT_USER -e RABBITMQ_DEFAULT_PASS=$env:SMPP_PILOT_RABBIT_PASSWORD rabbitmq:3.13-management-alpine | Out-Null
    if ($LASTEXITCODE) { throw 'Isolated RabbitMQ startup failed.' }
    $deadline = [DateTime]::UtcNow.AddSeconds(60)
    do { Start-Sleep -Seconds 2; docker exec $container rabbitmq-diagnostics -q check_running 2>&1 | Out-Null }
    until ($LASTEXITCODE -eq 0 -or [DateTime]::UtcNow -gt $deadline)
    if ($LASTEXITCODE) { throw 'Isolated RabbitMQ not ready.' }
    docker exec $container rabbitmq-plugins enable rabbitmq_stream | Out-Null
    if ($LASTEXITCODE) { throw 'RabbitMQ Streams unavailable.' }
    Write-Output 'PILOT_RABBIT_STREAMS=READY'
    if ($Preflight) {
        $env:SMPP_PILOT_RUN_ID = [guid]::NewGuid().ToString('D')
        dotnet run --project "$repo/tests/Manual/SmppPilot" -c Release -- --inspect-run $env:SMPP_PILOT_RUN_ID
        if ($LASTEXITCODE) { throw 'SQL runner preflight failed.' }
        Write-Output 'PILOT_PREFLIGHT_SQL_RUNNER=READY'
    } elseif ($DrainRunId) {
        [guid]::Parse($DrainRunId) | Out-Null
        dotnet run --project "$repo/tests/Manual/SmppPilot" -c Release -- --drain $DrainRunId
    } else {
        dotnet run --project "$repo/tests/Manual/SmppPilot" -c Release
    }
    if ($LASTEXITCODE) { throw 'SMPP pilot failed; inspect SQL run rows for unknown outcomes.' }
} catch {
    Write-Output ('PILOT_RUNNER_ERROR: ' + $_.Exception.GetType().Name)
    throw
} finally {
    foreach ($key in $old.Keys) { [Environment]::SetEnvironmentVariable($key,$old[$key]) }
    docker rm -fv $container 2>$null | Out-Null
}
