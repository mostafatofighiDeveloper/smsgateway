#requires -Version 7.4
param([switch]$Routing, [switch]$HostedLoad, [ValidateSet(0,1,3)][int]$TestLabParts = 0, [switch]$TestLabHosted, [switch]$TestLabFailedDlr, [switch]$TestLabInteractive, [switch]$TestLabManaged)
$ErrorActionPreference = 'Stop'
if ($TestLabParts -and ($Routing -or $HostedLoad)) { throw 'Select only one test mode.' }
if ($TestLabHosted -and !$TestLabParts) { throw 'Select -TestLabParts 1 or 3 for the hosted test.' }
if ($TestLabFailedDlr -and (!$TestLabHosted -or $TestLabParts -ne 1)) { throw 'Failed DLR requires -TestLabHosted -TestLabParts 1.' }
if ($TestLabInteractive -and (!$TestLabHosted -or $TestLabFailedDlr -or $TestLabParts -ne 1)) { throw 'Interactive lab requires -TestLabHosted -TestLabParts 1.' }
if ($TestLabManaged -and (!$TestLabHosted -or $TestLabInteractive -or $TestLabFailedDlr -or $TestLabParts -ne 1 -or !$env:CYCLE_STOP_FILE -or !$env:CYCLE_CREDENTIAL)) { throw 'Managed lab requires a dedicated stop file and credential.' }
$repo = Split-Path $PSScriptRoot -Parent
$project = Join-Path $repo 'tests/Manual/IisDispatch'
if (!$TestLabManaged) {
    dotnet build $project -c Release -v:q
    if ($LASTEXITCODE) { throw 'Build failed.' }
}
$scope = [guid]::NewGuid().ToString('N')
$previous = @{}
foreach ($key in 'CYCLE_SCOPE','TX02_RABBIT_USER','TX02_RABBIT_PASSWORD','TX02_RABBIT_PORT','TX02_SQL_CONNECTION','IIS_SIM_PROFILES','RABBITMQ_DEFAULT_USER','RABBITMQ_DEFAULT_PASS','TESTLAB_FIXTURE_PROFILES') {
    $previous[$key] = [Environment]::GetEnvironmentVariable($key)
}
$overrides = @()
$containers = @()
$processes = [Collections.Generic.List[Diagnostics.Process]]::new()
function Start-LabFixture([string]$name,[string]$url,[string]$probe,[hashtable]$settings) {
    $start = [Diagnostics.ProcessStartInfo]::new('dotnet')
    $start.UseShellExecute = $false
    $start.CreateNoWindow = $true
    $start.WorkingDirectory = Join-Path $repo "src/$name"
    foreach ($arg in "bin/Release/net10.0/$name.dll",'--urls',$url) { $start.ArgumentList.Add($arg) }
    foreach ($key in $settings.Keys) { $start.Environment[$key] = [string]$settings[$key] }
    $start.Environment['ASPNETCORE_ENVIRONMENT'] = 'Development'
    $start.Environment['DOTNET_ENVIRONMENT'] = 'Development'
    $start.Environment['Logging__LogLevel__Default'] = 'Warning'
    $process = [Diagnostics.Process]::Start($start)
    $processes.Add($process)
    for ($i=0; $i -lt 40 -and !$process.HasExited; $i++) {
        try { $null = Invoke-WebRequest "$url$probe" -TimeoutSec 2 -NoProxy; return }
        catch { Start-Sleep -Milliseconds 250 }
    }
    throw "Fixture did not bind $url"
}
function New-LabSecret { [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32)) }
function Get-LabHash([string]$value) { [Convert]::ToHexString([Security.Cryptography.SHA256]::HashData([Text.Encoding]::UTF8.GetBytes($value))) }
function Restart-Fixture([string]$path) {
    $offline = Join-Path $path 'app_offline.htm'
    New-Item -ItemType File -Path $offline -Value 'Local test restart' | Out-Null
    try { Start-Sleep -Seconds 2 }
    finally { Remove-Item -LiteralPath $offline }
}

try {
    $env:CYCLE_SCOPE = $scope
    $env:TX02_RABBIT_USER = "tx02-owner-$scope-1"
    $env:TX02_RABBIT_PASSWORD = [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32))
    $env:TX02_RABBIT_PORT = '15673'
    $env:TX02_SQL_CONNECTION = (Get-Content "$repo/src/SmsGateway.Api/appsettings.Development.json" -Raw | ConvertFrom-Json).ConnectionStrings.SmsGateway
    $root = 'D:\SmsGateway\ProviderSimulator'
    $env:IIS_SIM_PROFILES = "$root\operator\profiles.json"
    if (!$TestLabParts) { $profiles = Get-Content $env:IIS_SIM_PROFILES -Raw | ConvertFrom-Json }
    $env:RABBITMQ_DEFAULT_USER = $env:TX02_RABBIT_USER
    $env:RABBITMQ_DEFAULT_PASS = $env:TX02_RABBIT_PASSWORD
    $management = if ($HostedLoad) { @('-p','127.0.0.1:15682:15672') } else { @() }
    $rabbit = docker run @management -d --name "cycle-rabbit-$scope" -p 127.0.0.1:15673:5672 -p 127.0.0.1:15552:5552 -e RABBITMQ_DEFAULT_USER -e RABBITMQ_DEFAULT_PASS rabbitmq:3.13-management-alpine
    if ($LASTEXITCODE) { throw 'RabbitMQ startup failed.' }
    $containers += $rabbit
    $redis = docker run -d --name "cycle-redis-$scope" -p 127.0.0.1:16380:6379 mcr.microsoft.com/mirror/docker/library/redis:7.2 redis-server --save '' --appendonly no
    if ($LASTEXITCODE) { throw 'Redis startup failed.' }
    $containers += $redis
    $deadline = [DateTime]::UtcNow.AddSeconds(50)
    do {
        Start-Sleep -Seconds 2
        docker exec $rabbit rabbitmq-diagnostics -q check_running 2>&1 | Out-Null
    } until ($LASTEXITCODE -eq 0 -or [DateTime]::UtcNow -gt $deadline)
    if ($LASTEXITCODE) { throw 'RabbitMQ readiness failed.' }
    docker exec $rabbit rabbitmq-plugins enable rabbitmq_stream
    if ($LASTEXITCODE) { throw 'Streams unavailable.' }
    if ($TestLabParts) {
        foreach ($port in @(5221,5222,5223,5224) + $(if ($TestLabInteractive) { 7211 } else { 7213,7214 })) {
            $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback,$port)
            try { $listener.Start() } finally { $listener.Stop() }
        }
        $fixtures = foreach ($index in 0..2) {
            $name = "Lab-$scope-$index"
            $port = 5221+$index
            $submit = New-LabSecret
            $dlr = New-LabSecret
            $success = if ($index -eq 2 -or ($TestLabFailedDlr -and $index -eq 0)) { 0 } else { 100 }
            Start-LabFixture SmsGateway.ProviderSimulator "http://127.0.0.1:$port" '/stats' @{
                Simulator__Name=$name; Simulator__SubmitTokenSha256=(Get-LabHash $submit)
                Simulator__DlrToken=$dlr; Simulator__CallbackUrl='http://127.0.0.1:5224/internal/simulator/dlr'
                Simulator__DeliverySuccessPercent=$success; Simulator__SubmitFailurePercent=0
            }
            @{ Name=$name; Port=$port; SubmitToken=$submit; DlrTokenSha256=(Get-LabHash $dlr); GatewayPort=5224 }
        }
        if (!$TestLabInteractive) { Start-LabFixture SmsGateway.Admin 'https://localhost:7214' '/Admin/TestLab' @{ TestLab__ApiBaseUrl='https://localhost:7213' } }
        $env:TESTLAB_FIXTURE_PROFILES = ConvertTo-Json -InputObject @($fixtures) -Compress
    }
    else {
      foreach ($index in 0..2) {
        $profile = $profiles[$index]
        if ($profile.Name -ne "Smsgateway-Simulator-$($index+1)" -or $profile.Port -ne 5191+$index -or $profile.GatewayPort -ne 5180) {
            throw 'Unexpected simulator profile.'
        }
        $path = Join-Path $root $profile.Name
        $settings = (Get-Content "$path/appsettings.json" -Raw | ConvertFrom-Json).Simulator
        if ($settings.CallbackUrl -ne 'http://127.0.0.1:5180/internal/simulator/dlr') { throw 'Unexpected callback.' }
        $overlay = Join-Path $path 'appsettings.Production.json'
        $success = if ($index -eq 2) { 0 } else { 100 }
        $json = @{ Simulator = @{ SubmitFailurePercent = 0; DeliverySuccessPercent = $success } } | ConvertTo-Json
        if ($HostedLoad) {
            $delay = if ($index -eq 2) { 450 } else { 1150 }
            $json = @{ Simulator = @{ SubmitFailurePercent=0; DeliverySuccessPercent=$success; MaxPending=1; MinDeliveryDelayMs=$delay; MaxDeliveryDelayMs=$delay } } | ConvertTo-Json
        }
        New-Item -ItemType File -Path $overlay -Value $json | Out-Null
        $overrides += $overlay
        Restart-Fixture $path
      }
    }
    if ($TestLabParts) {
        $prefix = if ($TestLabHosted) { '--lab-hosted' } else { '--lab' }
        $suffix = if ($TestLabParts -eq 1) { 'single' } else { 'multipart' }
        $mode = if ($TestLabManaged) { '--lab-hosted-managed' } elseif ($TestLabInteractive) { '--lab-hosted-interactive' } elseif ($TestLabFailedDlr) { '--lab-hosted-failed' } else { "$prefix-$suffix" }
        dotnet run --project $project -c Release --no-build -- $mode
    } elseif ($HostedLoad) {
        $auth = [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes("$($env:TX02_RABBIT_USER):$($env:TX02_RABBIT_PASSWORD)"))
        $api = @{ Headers=@{Authorization="Basic $auth"}; Method='Put'; ContentType='application/json'; NoProxy=$true; MaximumRedirection=0 }
        $users = foreach ($i in 1..9) {
            $name = "tx02-owner-$([guid]::NewGuid().ToString('N'))-1"
            Invoke-RestMethod @api -Uri "http://127.0.0.1:15682/api/users/$name" -Body (@{password=$env:TX02_RABBIT_PASSWORD;tags=''} | ConvertTo-Json) | Out-Null
            Invoke-RestMethod @api -Uri "http://127.0.0.1:15682/api/permissions/%2F/$name" -Body '{"configure":".*","write":".*","read":".*"}' | Out-Null
            $name
        }
        dotnet run --project $project -c Release --no-build -- --hosted-load @users
    } elseif ($Routing) {
        $other = "tx02-owner-$([guid]::NewGuid().ToString('N'))-1"
        docker exec $rabbit sh -c 'rabbitmqctl add_user "$1" "$RABBITMQ_DEFAULT_PASS" && rabbitmqctl set_permissions -p / "$1" ".*" ".*" ".*"' sh $other
        if ($LASTEXITCODE) { throw 'Second test user failed.' }
        dotnet run --project $project -c Release --no-build -- --routing $other
    } else {
        dotnet run --project $project -c Release --no-build -- --full
    }
    if ($LASTEXITCODE) { throw 'Full-cycle test failed.' }
} finally {
    foreach ($process in $processes) {
        if (!$process.HasExited) { $process.Kill(); $null = $process.WaitForExit(5000) }
        $process.Dispose()
    }
    foreach ($key in $previous.Keys) { [Environment]::SetEnvironmentVariable($key, $previous[$key]) }
    $cleanupErrors = @()
    foreach ($overlay in $overrides) {
        try {
            Remove-Item -LiteralPath $overlay
            Restart-Fixture (Split-Path $overlay -Parent)
        } catch { $cleanupErrors += $overlay }
    }
    foreach ($id in $containers) {
        docker rm -fv $id | Out-Null
        if ($LASTEXITCODE) { $cleanupErrors += $id }
    }
    if ($cleanupErrors.Count) { throw "Check fixture cleanup: $cleanupErrors" }
}
