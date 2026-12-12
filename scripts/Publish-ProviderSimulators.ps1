param(
    [string] $Root = 'D:\SmsGateway\ProviderSimulator',
    [int] $FirstPort = 5191,
    [int] $GatewayPort = 5180,
    [switch] $RegisterIis,
    [switch] $Refresh
)

$ErrorActionPreference = 'Stop'
if ($Root -notmatch '^[dD]:[\\/]' -or $FirstPort -lt 1024 -or $FirstPort -gt 65533 -or
    $GatewayPort -lt 1024 -or $GatewayPort -gt 65535 -or $GatewayPort -in ($FirstPort..($FirstPort + 2))) {
    throw 'Use an absolute D: directory and distinct development ports.'
}
$rootPath = [IO.Path]::GetFullPath($Root)
$profiles = Join-Path $rootPath 'operator'
$manifest = Join-Path $profiles 'profiles.json'

if ($RegisterIis) {
    $principal = [Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()
    if (-not $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
        throw 'IIS registration requires an elevated PowerShell. Published files can be prepared without elevation.'
    }
    $appcmd = Join-Path $env:windir 'System32\inetsrv\appcmd.exe'
    function Invoke-Iis([string[]] $Arguments) {
        $result = & $appcmd @Arguments
        if ($LASTEXITCODE -ne 0) { throw "IIS command failed: $($Arguments[0]) $($Arguments[1])" }
        return $result
    }
    if ((Invoke-Iis @('list','config','/section:system.webServer/globalModules') | Out-String) -notmatch 'AspNetCoreModuleV2') {
        throw 'Install the ASP.NET Core Hosting Bundle with AspNetCoreModuleV2 and restart IIS.'
    }
    $entries = Get-Content -LiteralPath $manifest -Raw | ConvertFrom-Json
    $siteNames = @(Invoke-Iis @('list','site','/text:name'))
    $poolNames = @(Invoke-Iis @('list','apppool','/text:name'))
    foreach ($entry in $entries) {
        $path = Join-Path $rootPath $entry.Name
        if (-not (Test-Path -LiteralPath (Join-Path $path 'web.config'))) { throw "Missing publish files for $($entry.Name)." }
        if ($siteNames -contains $entry.Name -or $poolNames -contains $entry.Name -or
            (Get-NetTCPConnection -State Listen -LocalPort $entry.Port -ErrorAction SilentlyContinue)) {
            throw "An IIS site, pool, or listener already uses $($entry.Name) or port $($entry.Port)."
        }
    }
    $createdPools = [Collections.Generic.List[string]]::new()
    $createdSites = [Collections.Generic.List[string]]::new()
    try {
        foreach ($entry in $entries) {
            $name = $entry.Name
            $path = Join-Path $rootPath $name
            Invoke-Iis @('add','apppool',"/name:$name",'/managedRuntimeVersion:') | Out-Null
            $createdPools.Add($name)
            & icacls.exe $path /grant "IIS AppPool\${name}:(OI)(CI)(RX)" | Out-Null
            if ($LASTEXITCODE -ne 0) { throw "Unable to grant read access to $name." }
            Invoke-Iis @('add','site',"/name:$name","/physicalPath:$path","/bindings:http/127.0.0.1:$($entry.Port):") | Out-Null
            $createdSites.Add($name)
            Invoke-Iis @('set','app',"$name/","/applicationPool:$name") | Out-Null
            Invoke-Iis @('set','config',$name,'/section:system.webServer/security/authentication/anonymousAuthentication',
                '/enabled:true','/userName:','/commit:apphost') | Out-Null
            Invoke-Iis @('start','site',"/site.name:$name") | Out-Null
        }
    } catch {
        foreach ($name in $createdSites) { & $appcmd delete site "/site.name:$name" | Out-Null }
        foreach ($name in $createdPools) { & $appcmd delete apppool "/apppool.name:$name" | Out-Null }
        throw
    }
    $entries | ForEach-Object { "IIS $($_.Name): http://127.0.0.1:$($_.Port)/" }
    return
}

$env:TEMP = 'D:\Temp'
$env:TMP = $env:TEMP
$repo = Split-Path $PSScriptRoot -Parent
$package = Join-Path $rootPath 'package'
if ((Test-Path -LiteralPath $manifest) -and -not $Refresh) { throw 'Use -Refresh to preserve existing settings and credentials.' }
if ($Refresh -and -not (Test-Path -LiteralPath $manifest)) { throw 'No existing simulator profiles to refresh.' }
New-Item -ItemType Directory -Path $profiles,$package -Force | Out-Null
$userSid = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
& icacls.exe $profiles /inheritance:r /grant:r "*${userSid}:(OI)(CI)(F)" '*S-1-5-32-544:(OI)(CI)(F)' | Out-Null
if ($LASTEXITCODE -ne 0) { throw 'Unable to protect the local operator manifest.' }
dotnet publish (Join-Path $repo 'src\SmsGateway.ProviderSimulator') -c Release -o $package
if ($LASTEXITCODE -ne 0) { throw 'Simulator publish failed.' }
if ($Refresh) {
    foreach ($entry in @(Get-Content -LiteralPath $manifest -Raw | ConvertFrom-Json)) {
        if (Get-NetTCPConnection -State Listen -LocalPort $entry.Port -ErrorAction SilentlyContinue) {
            throw "Stop the simulator on port $($entry.Port) before refreshing."
        }
    }
    foreach ($entry in @(Get-Content -LiteralPath $manifest -Raw | ConvertFrom-Json)) {
        $target = Join-Path $rootPath $entry.Name
        Get-ChildItem -LiteralPath $package | Where-Object Name -NotLike 'appsettings*.json' | Copy-Item -Destination $target -Recurse -Force
        "Refreshed $($entry.Name)."
    }
    return
}

function New-Token {
    $bytes = New-Object byte[] 32
    $rng = [Security.Cryptography.RandomNumberGenerator]::Create()
    try { $rng.GetBytes($bytes) } finally { $rng.Dispose() }
    return ([BitConverter]::ToString($bytes)).Replace('-', '')
}
function Get-TokenHash([string] $Token) {
    $sha = [Security.Cryptography.SHA256]::Create()
    try { return ([BitConverter]::ToString($sha.ComputeHash([Text.Encoding]::UTF8.GetBytes($Token)))).Replace('-', '') }
    finally { $sha.Dispose() }
}

$entries = for ($index = 0; $index -lt 3; $index++) {
    $name = "Smsgateway-Simulator-$($index + 1)"
    $port = $FirstPort + $index
    $target = Join-Path $rootPath $name
    if (Test-Path -LiteralPath $target) { throw "Publish folder already exists: $target" }
    New-Item -ItemType Directory -Path $target | Out-Null
    & icacls.exe $target /inheritance:r /grant:r "*${userSid}:(OI)(CI)(F)" '*S-1-5-32-544:(OI)(CI)(F)' | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "Unable to protect $name credentials." }
    Get-ChildItem -LiteralPath $package | Copy-Item -Destination $target -Recurse
    $submit = New-Token
    $delivery = New-Token
    @{
        Simulator = @{
            Name = $name; SubmitTokenSha256 = (Get-TokenHash $submit); DlrToken = $delivery
            CallbackUrl = "http://127.0.0.1:$GatewayPort/internal/simulator/dlr"
            SubmissionsPerSecond = @(12, 8, 4)[$index]; ResponseDelayMs = @(30, 90, 180)[$index]
            SubmitFailurePercent = @(0, 5, 15)[$index]; DeliverySuccessPercent = @(95, 80, 60)[$index]
            MinDeliveryDelayMs = @(80, 200, 350)[$index]; MaxDeliveryDelayMs = @(300, 700, 1200)[$index]
            MaxPending = @(64, 48, 32)[$index]; Workers = 2; MaxCallbackAttempts = 4
        }
    } | ConvertTo-Json -Depth 4 | Set-Content -LiteralPath (Join-Path $target 'appsettings.json') -Encoding UTF8
    [pscustomobject]@{ Name = $name; Port = $port; SubmitToken = $submit; DlrTokenSha256 = (Get-TokenHash $delivery); GatewayPort = $GatewayPort }
}
$entries | ConvertTo-Json | Set-Content -LiteralPath $manifest -Encoding UTF8
$entries | ForEach-Object { "Published $($_.Name): http://127.0.0.1:$($_.Port)/" }
