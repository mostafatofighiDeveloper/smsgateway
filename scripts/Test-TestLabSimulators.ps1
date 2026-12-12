param([int]$FirstPort = 5201)

$ErrorActionPreference = 'Stop'
$repo = Split-Path $PSScriptRoot -Parent
$processes = [Collections.Generic.List[Diagnostics.Process]]::new()
$environment = [Collections.Generic.Dictionary[string,string]]::new()
function Set-Local([string]$Name,[string]$Value) { $environment[$Name] = $Value }
function New-Token { [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32)) }
function Get-Hash([string]$Value) { [Convert]::ToHexString([Security.Cryptography.SHA256]::HashData([Text.Encoding]::UTF8.GetBytes($Value))) }
function Start-Local([string]$Project,[string]$Address,[string]$Probe) {
    $start = [Diagnostics.ProcessStartInfo]::new('dotnet')
    $start.UseShellExecute = $false
    $start.CreateNoWindow = $true
    $start.WorkingDirectory = Join-Path $repo "src/$Project"
    foreach ($arg in "bin/Release/net10.0/$Project.dll",'--urls',$Address) { $start.ArgumentList.Add($arg) }
    foreach ($entry in $environment.GetEnumerator()) { $start.Environment[$entry.Key] = $entry.Value }
    $process = [Diagnostics.Process]::Start($start)
    $processes.Add($process)
    for ($i=0; $i -lt 40 -and !$process.HasExited; $i++) {
        try { $null = Invoke-WebRequest "$Address$Probe" -TimeoutSec 2; return }
        catch { Start-Sleep -Milliseconds 250 }
    }
    throw "$Project did not start on $Address"
}
function Assert($Condition,[string]$Message) { if (!$Condition) { throw $Message } }

if ($FirstPort -lt 1024 -or $FirstPort -gt 65534 -or @($FirstPort,($FirstPort+1)) -match '^(5180|519[1-3]|721[34])$') {
    throw 'Use two unused local simulator ports.'
}
$config = Get-Content (Join-Path $repo 'src/SmsGateway.Api/appsettings.Development.json') -Raw | ConvertFrom-Json
$sql = [System.Data.SqlClient.SqlConnectionStringBuilder]::new(($config.ConnectionStrings.SmsGateway -replace '(?i);\s*Command Timeout\s*=\s*\d+',''))
Assert ($sql.DataSource -eq '.\MainServer' -and $sql.InitialCatalog -eq 'SmsGatewayDB') 'Expected local development SQL'
$api = 'https://localhost:7213'
$admin = 'https://localhost:7214'
$ports = @($FirstPort,($FirstPort+1))
$suffix = [Guid]::NewGuid().ToString('N').Substring(0,8)
$credential = New-Token

try {
    Set-Local ASPNETCORE_ENVIRONMENT Development
    Set-Local DOTNET_ENVIRONMENT Development
    Set-Local Logging__LogLevel__Default Warning
    Set-Local Simulator__EnableTestLabControl true
    $before = @(5191..5193 | ForEach-Object { Invoke-RestMethod "http://127.0.0.1:$_/stats" -TimeoutSec 3 })
    for ($i=0;$i -lt 2;$i++) {
        $name = "Lab-$suffix-$i"
        $base = "http://127.0.0.1:$($ports[$i])"
        $secret = New-Token
        Set-Local Simulator__Name $name
        Set-Local Simulator__SubmitTokenSha256 (Get-Hash $secret)
        Set-Local Simulator__DlrToken (New-Token)
        Set-Local Simulator__CallbackUrl 'http://127.0.0.1:7213/internal/simulator/dlr'
        Set-Local Simulator__MaxPending '128'
        Start-Local SmsGateway.ProviderSimulator $base '/stats'
        Set-Local "TestLab__Simulators__${i}__Name" $name
        Set-Local "TestLab__Simulators__${i}__Endpoint" $base
        Set-Local "TestLab__Simulators__${i}__Tps" '20'
        Set-Local "TestLab__Simulators__${i}__Token" $secret
    }
    for ($i=0;$i -lt 3;$i++) {
        $slot = $i + 2
        Set-Local "TestLab__Simulators__${slot}__Name" $before[$i].name
        Set-Local "TestLab__Simulators__${slot}__Endpoint" "http://127.0.0.1:$(5191+$i)"
        Set-Local "TestLab__Simulators__${slot}__Tps" ([string](@(12,8,4)[$i]))
    }
    Set-Local TestLab__Enabled true
    Set-Local TestLab__TrustedClient__Sha256 (Get-Hash $credential)
    Set-Local TestLab__TrustedClient__ExpiresAt ([DateTimeOffset]::UtcNow.AddMinutes(10).ToString('o'))
    foreach ($section in 'DispatchScheduling','Settlement','DlrProcessing','Tx02Relay','Tx14Materializer','Tx14Bytes') {
        Set-Local "${section}__Enabled" false
    }
    Start-Local SmsGateway.Api $api '/health/live'
    Set-Local TestLab__ApiBaseUrl $api
    Start-Local SmsGateway.Admin $admin '/Admin/TestLab'
    $page = Invoke-WebRequest "$admin/Admin/TestLab" -SessionVariable labSession
    $csrf = [regex]::Match($page.Content,'name="__RequestVerificationToken" type="hidden" value="([^"]+)"').Groups[1].Value
    Assert ($csrf.Length -gt 0 -and $page.Content.Contains('simulatorEditor')) 'Missing editor or antiforgery token'
    function Invoke-Panel([string]$Path,$Payload,[int]$Expected=200) {
        $form = @{ credential=$credential; __RequestVerificationToken=$csrf }
        if ($null -ne $Payload) { $form.payload = ConvertTo-Json -InputObject $Payload -Compress -Depth 5 }
        $response = Invoke-WebRequest "$admin/Admin/TestLab/$Path" -Method Post -Body $form -WebSession $labSession -SkipHttpErrorCheck -TimeoutSec 12
        Assert ($response.StatusCode -eq $Expected) "$Path expected $Expected, received $($response.StatusCode)"
        if ($response.Content) { return ConvertFrom-Json -InputObject $response.Content }
    }
    $health = Invoke-Panel 'status' $null
    $observed = @($health.simulators | Where-Object state -eq 'OK').Count
    Assert ($observed -eq 5) "Expected three IIS and two isolated simulators, got $observed"
    $input = @{ name="Lab-$suffix-0"; protocol='HTTP'; endpoint="http://127.0.0.1:$FirstPort"; tps=7; maxPending=128
                responseDelayMs=20;submitFailurePercent=0;deliverySuccessPercent=85;minDeliveryDelayMs=100;maxDeliveryDelayMs=1500 }
    $nonLocal = $input.Clone()
    $nonLocal.endpoint = 'http://example.invalid:5200'
    $null = Invoke-Panel 'simulators/create' $nonLocal 400
    $a = Invoke-Panel 'simulators/create' $input 201
    Assert ($a.runtimeStatus -eq 'CONNECTED' -and $a.runtime.configuredTps -eq 7) 'Create was not applied'
    $aId = $a.configuration.simulatorId
    $baseB = "http://127.0.0.1:$($ports[1])"
    $b = Invoke-Panel "simulators/$aId/clone" @{expectedVersion=1;name="Lab-$suffix-1";endpoint=$baseB} 201
    $bId = $b.configuration.simulatorId
    $input.name = "Lab-$suffix-1"
    $input.endpoint = $baseB
    $input.tps = 19
    $b = Invoke-Panel "simulators/$bId/update" @{expectedVersion=1;input=$input}
    Assert ($b.runtimeStatus -eq 'CONNECTED' -and $b.runtime.configuredTps -eq 19) 'Edit was not applied'
    $null = Invoke-Panel "simulators/$bId/update" @{expectedVersion=1;input=$input} 409
    foreach ($entry in @(@('start','Running'),@('drain','Stopped'),@('start','Running'),@('stop','Stopped'),@('disable','Disabled'))) {
        $b = Invoke-Panel "simulators/$bId/commands" @{expectedVersion=$b.configuration.version;action=$entry[0]}
        Assert ($b.runtimeStatus -eq 'CONNECTED' -and $b.runtime.state -eq $entry[1]) "Runtime failed $($entry[0])"
    }
    $null = Invoke-Panel "simulators/$bId/commands" @{expectedVersion=$b.configuration.version;action='start'} 409
    $items = @(Invoke-Panel 'simulators/list' $null)
    Assert (@($items | Where-Object { $_.configuration.simulatorId -in @($aId,$bId) }).Count -eq 2) 'SQL profiles missing'
    Assert ($a.runtime.received -eq 0 -and $b.runtime.received -eq 0) 'Unexpected submit in isolated simulators'
    for ($i=0;$i -lt 3;$i++) {
        $after = Invoke-RestMethod "http://127.0.0.1:$(5191+$i)/stats"
        Assert ($before[$i].received -eq $after.received) 'IIS received count changed'
    }
    "TEST_LAB_SIMULATORS_PASS IIS=3 observed managed=2 TPS=7,19 external=400 stale=409 disabledStart=409 submits=0"
}
finally {
    foreach ($process in $processes) {
        if (!$process.HasExited) { $process.Kill(); $null = $process.WaitForExit(5000) }
        $process.Dispose()
    }
}
