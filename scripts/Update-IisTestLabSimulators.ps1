$ErrorActionPreference = 'Stop'
$root = 'D:\SmsGateway\ProviderSimulator'
$repo = Split-Path $PSScriptRoot -Parent
$profiles = @(Get-Content "$root\operator\profiles.json" -Raw | ConvertFrom-Json)
if ($profiles.Count -ne 3) { throw 'Expected three local IIS simulator profiles.' }
$stage = Join-Path ([IO.Path]::GetTempPath()) "testlab-iis-$([Guid]::NewGuid().ToString('N'))"
dotnet publish "$repo\src\SmsGateway.ProviderSimulator" -c Release -o $stage
if ($LASTEXITCODE) { throw 'Publish failed.' }

function Wait-Stats([int]$Port) {
    for ($i=0; $i -lt 30; $i++) {
        try { return Invoke-RestMethod "http://127.0.0.1:$Port/stats" -TimeoutSec 2 -NoProxy }
        catch { Start-Sleep -Milliseconds 250 }
    }
    throw "Simulator $Port did not return stats."
}

$sites = foreach ($index in 0..2) {
    $profile = $profiles[$index]
    if ($profile.Name -ne "Smsgateway-Simulator-$($index+1)" -or $profile.Port -ne 5191+$index) {
        throw 'Unexpected site identity.'
    }
    $folder = Join-Path $root $profile.Name
    $offline = Join-Path $folder 'app_offline.htm'
    $overlay = Join-Path $folder 'appsettings.Production.json'
    if ((Test-Path -LiteralPath $offline) -or (Test-Path -LiteralPath $overlay)) { throw "Existing override at $folder." }
    foreach ($file in 'SmsGateway.ProviderSimulator.deps.json','SmsGateway.ProviderSimulator.runtimeconfig.json') {
        if ((Get-FileHash "$folder\$file").Hash -ne (Get-FileHash "$stage\$file").Hash) {
            throw "$file changed. Use a full IIS deployment."
        }
    }
    $stats = Wait-Stats $profile.Port
    if ($stats.name -ne $profile.Name -or $stats.remaining -ne 0) { throw "Wrong identity or pending work: $($profile.Name)." }
    [pscustomobject]@{ Profile=$profile; Folder=$folder; Offline=$offline; Overlay=$overlay
        SettingsHash=(Get-FileHash "$folder\appsettings.json").Hash }
}

foreach ($site in $sites) {
    $file = 'SmsGateway.ProviderSimulator.dll'
    $destination = Join-Path $site.Folder $file
    $backup = Join-Path $stage "$($site.Profile.Name).backup.dll"
    Copy-Item -LiteralPath $destination -Destination $backup
    $overlayCreated = $false
    $offlineCreated = $false
    $binaryChanged = $false
    try {
        New-Item -ItemType File -Path $site.Offline -Value 'Local simulator update' | Out-Null
        $offlineCreated = $true
        for ($i=0; $i -lt 25; $i++) {
            try {
                Copy-Item -LiteralPath (Join-Path $stage $file) -Destination $destination -Force
                $binaryChanged = $true
                break
            } catch {
                if ($i -eq 24) { throw }
                Start-Sleep -Milliseconds 400
            }
        }
        New-Item -ItemType File -Path $site.Overlay -Value '{"Simulator":{"EnableTestLabControl":true}}' | Out-Null
        $overlayCreated = $true
        Remove-Item -LiteralPath $site.Offline
        $offlineCreated = $false
        $stats = Wait-Stats $site.Profile.Port
        if ($stats.name -ne $site.Profile.Name -or $stats.state -ne 'Stopped' -or
            (Get-FileHash "$($site.Folder)\appsettings.json").Hash -ne $site.SettingsHash) {
            throw 'Unexpected runtime state or settings changed.'
        }
        "IIS_UPDATED port=$($site.Profile.Port) state=$($stats.state) settings=unchanged"
    } catch {
        if ($binaryChanged -and !$offlineCreated) {
            New-Item -ItemType File -Path $site.Offline -Value 'Local simulator rollback' | Out-Null
            $offlineCreated = $true
        }
        if ($overlayCreated) { Remove-Item -LiteralPath $site.Overlay }
        if ($binaryChanged) {
            for ($i=0; $i -lt 25; $i++) {
                try { Copy-Item -LiteralPath $backup -Destination $destination -Force; break }
                catch { if ($i -eq 24) { throw }; Start-Sleep -Milliseconds 400 }
            }
        }
        if ($offlineCreated) { Remove-Item -LiteralPath $site.Offline }
        throw
    }
}
