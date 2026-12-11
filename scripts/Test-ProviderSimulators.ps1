param(
    [string] $Root = 'D:\SmsGateway\ProviderSimulator',
    [int] $RabbitPort = 5673,
    [switch] $StartPublishedProcesses
)

$ErrorActionPreference = 'Stop'
$env:TEMP = 'D:\Temp'
$env:TMP = $env:TEMP
$repo = Split-Path $PSScriptRoot -Parent
$entries = @(Get-Content -LiteralPath (Join-Path $Root 'operator\profiles.json') -Raw | ConvertFrom-Json)
$config = Get-Content -LiteralPath (Join-Path $repo 'src\SmsGateway.Api\appsettings.Development.json') -Raw | ConvertFrom-Json
$sqlConnection = $config.ConnectionStrings.SmsGateway
if ([System.Data.SqlClient.SqlConnectionStringBuilder]::new($sqlConnection).InitialCatalog -ne 'SmsGatewayDB') {
    throw 'The smoke test requires SmsGatewayDB development.'
}
if (-not $env:TX02_RABBIT_USER -or -not $env:TX02_RABBIT_PASSWORD) {
    throw 'Set the development broker credentials in TX02_RABBIT_USER and TX02_RABBIT_PASSWORD.'
}
$gatewayPort = $entries[0].GatewayPort
$working = Join-Path $env:TEMP ('smsgateway-sim-check-' + [Guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $working | Out-Null
$processes = [Collections.Generic.List[Diagnostics.Process]]::new()

function Start-LocalDotnet([string] $Directory, [string] $Dll, [int] $Port, [string] $Name) {
    if (Get-NetTCPConnection -State Listen -LocalPort $Port -ErrorAction SilentlyContinue) { throw "Port $Port is busy." }
    $process = Start-Process dotnet -ArgumentList @($Dll, '--urls', "http://127.0.0.1:$Port") -WorkingDirectory $Directory `
        -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $working "$Name.out") `
        -RedirectStandardError (Join-Path $working "$Name.err")
    $processes.Add($process)
}

function Wait-Local([string] $Url) {
    for ($index = 0; $index -lt 50; $index++) {
        try {
            Invoke-WebRequest -Uri $Url -UseBasicParsing -TimeoutSec 2 | Out-Null
            return
        } catch { Start-Sleep -Milliseconds 200 }
    }
    throw "Unavailable endpoint: $Url. See process logs in $working."
}

try {
    $env:ASPNETCORE_ENVIRONMENT = 'Development'
    $env:ConnectionStrings__SmsGateway = $sqlConnection
    $env:DlrProcessing__Enabled = 'true'
    $env:DlrProcessing__Host = '127.0.0.1'
    $env:DlrProcessing__Port = [string]$RabbitPort
    $env:DlrProcessing__VirtualHost = '/'
    $env:DlrProcessing__User = $env:TX02_RABBIT_USER
    $env:DlrProcessing__Password = $env:TX02_RABBIT_PASSWORD
    $env:DlrProcessing__Queue = 'simulator-smoke-' + [Guid]::NewGuid().ToString('N')
    $env:DlrProcessing__Simulator__Enabled = 'true'
    for ($i = 0; $i -lt $entries.Count; $i++) {
        [Environment]::SetEnvironmentVariable("DlrProcessing__Simulator__Providers__${i}__ProviderAccount", $entries[$i].Name)
        [Environment]::SetEnvironmentVariable("DlrProcessing__Simulator__Providers__${i}__TokenSha256", $entries[$i].DlrTokenSha256)
    }
    $api = Join-Path $repo 'src\SmsGateway.Api\bin\Release\net10.0'
    Start-LocalDotnet $api 'SmsGateway.Api.dll' $gatewayPort 'gateway'
    Wait-Local "http://127.0.0.1:$gatewayPort/health/live"

    foreach ($entry in $entries) {
        if ($StartPublishedProcesses) {
            Start-LocalDotnet (Join-Path $Root $entry.Name) 'SmsGateway.ProviderSimulator.dll' $entry.Port $entry.Name
        }
        $url = "http://127.0.0.1:$($entry.Port)"
        Wait-Local "$url/"
        $page = Invoke-WebRequest -Uri "$url/" -UseBasicParsing
        if ($page.Content -notmatch 'id="remaining"' -or $page.Content -notmatch 'id="sent"') { throw 'Dashboard counters are missing.' }
        $before = Invoke-RestMethod "$url/stats"
        $headers = @{ Authorization = 'Bearer ' + $entry.SubmitToken }
        $body = @{ requestId = [Guid]::NewGuid() } | ConvertTo-Json -Compress
        $accepted = $null
        for ($try = 0; $try -lt 10 -and -not $accepted; $try++) {
            try { $accepted = Invoke-RestMethod "$url/submit" -Method Post -Headers $headers -ContentType 'application/json' -Body $body }
            catch {
                if (-not $_.Exception.Response -or [int]$_.Exception.Response.StatusCode -notin @(429,503)) { throw }
                Start-Sleep -Milliseconds 300
            }
        }
        if (-not $accepted.providerMessageId) { throw "No accepted submission from $($entry.Name)." }
        $replay = Invoke-RestMethod "$url/submit" -Method Post -Headers $headers -ContentType 'application/json' -Body $body
        if ($replay.providerMessageId -ne $accepted.providerMessageId) { throw 'Provider submission replay changed its identity.' }
        $sql = [System.Data.SqlClient.SqlConnection]::new($sqlConnection)
        try {
            $sql.Open()
            $query = $sql.CreateCommand()
            $query.CommandText = @'
SELECT RawPayload FROM integration.InboundReceipts
WHERE ProviderAccount = @account AND ProcessingState = 'PendingCorrelation'
  AND JSON_VALUE(CASE WHEN ISJSON(CONVERT(varchar(max), RawPayload)) = 1
      THEN CONVERT(varchar(max), RawPayload) ELSE '{}' END, '$.externalId') = @external;
'@
            $null = $query.Parameters.Add('@account', [Data.SqlDbType]::VarChar, 128)
            $null = $query.Parameters.Add('@external', [Data.SqlDbType]::VarChar, 128)
            $query.Parameters['@account'].Value = $entry.Name
            $query.Parameters['@external'].Value = $accepted.providerMessageId
            $verified = $false
            for ($poll = 0; $poll -lt 80; $poll++) {
                $bytes = $query.ExecuteScalar()
                $stats = Invoke-RestMethod "$url/stats"
                if ($bytes -and $stats.sent -eq ($before.sent + 1) -and $stats.remaining -eq $before.remaining) {
                    $dlr = [Text.Encoding]::UTF8.GetString($bytes) | ConvertFrom-Json
                    if ($dlr.outcome -notin @('Delivered','Failed')) { throw 'Invalid delivery outcome.' }
                    "$($entry.Name) port=$($entry.Port) dashboard=ok replay=ok gateway=ACK sql=pending outcome=$($dlr.outcome)"
                    $verified = $true
                    break
                }
                Start-Sleep -Milliseconds 150
            }
            if (-not $verified) { throw "No verified DLR from $($entry.Name). See $working." }
        } finally { $sql.Dispose() }
    }
} finally {
    foreach ($process in $processes) {
        if (-not $process.HasExited) { Stop-Process -Id $process.Id }
        $process.Dispose()
    }
}
