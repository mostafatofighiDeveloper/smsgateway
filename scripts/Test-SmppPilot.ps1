#requires -Version 7.4
$ErrorActionPreference = 'Stop'
if (!$env:SMPP_PILOT_USER -or !$env:SMPP_PILOT_PASSWORD) { throw 'Set SMPP_PILOT_USER and SMPP_PILOT_PASSWORD in this shell.' }
$repo = Split-Path $PSScriptRoot -Parent
$scope = [guid]::NewGuid().ToString('N')
$container = "smpp-pilot-rabbit-$scope"
$old = @{}
foreach ($key in 'SMPP_PILOT_SQL','SMPP_PILOT_RABBIT_USER','SMPP_PILOT_RABBIT_PASSWORD') { $old[$key] = [Environment]::GetEnvironmentVariable($key) }
try {
    $env:SMPP_PILOT_SQL = (Get-Content "$repo/src/SmsGateway.Api/appsettings.Development.json" -Raw | ConvertFrom-Json).ConnectionStrings.SmsGateway
    $env:SMPP_PILOT_RABBIT_USER = "smpp-pilot-$scope"
    $env:SMPP_PILOT_RABBIT_PASSWORD = [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32))
    $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback,15552)
    try { $listener.Start() } finally { $listener.Stop() }
    docker run -d --name $container -p 127.0.0.1:15552:5552 -e RABBITMQ_DEFAULT_USER=$env:SMPP_PILOT_RABBIT_USER -e RABBITMQ_DEFAULT_PASS=$env:SMPP_PILOT_RABBIT_PASSWORD rabbitmq:3.13-management-alpine | Out-Null
    if ($LASTEXITCODE) { throw 'Isolated RabbitMQ startup failed.' }
    $deadline = [DateTime]::UtcNow.AddSeconds(60)
    do { Start-Sleep -Seconds 2; docker exec $container rabbitmq-diagnostics -q check_running 2>&1 | Out-Null }
    until ($LASTEXITCODE -eq 0 -or [DateTime]::UtcNow -gt $deadline)
    if ($LASTEXITCODE) { throw 'Isolated RabbitMQ not ready.' }
    docker exec $container rabbitmq-plugins enable rabbitmq_stream | Out-Null
    if ($LASTEXITCODE) { throw 'RabbitMQ Streams unavailable.' }
    dotnet run --project "$repo/tests/Manual/SmppPilot" -c Release
    if ($LASTEXITCODE) { throw 'SMPP pilot failed; inspect SQL run rows for unknown outcomes.' }
} finally {
    foreach ($key in $old.Keys) { [Environment]::SetEnvironmentVariable($key,$old[$key]) }
    docker rm -fv $container 2>$null | Out-Null
}
