param(
    [string] $ManagementUrl = 'http://127.0.0.1:15672',
    [int] $RequiredIndependentHosts = 3
)

$ErrorActionPreference = 'Stop'
if ($RequiredIndependentHosts -lt 3) {
    throw 'At least three independent RabbitMQ hosts are required for this preflight.'
}
if (-not $env:TX02_RABBIT_USER -or -not $env:TX02_RABBIT_PASSWORD) {
    throw 'Set TX02_RABBIT_USER and TX02_RABBIT_PASSWORD outside Git.'
}
if (-not $env:TX02_SQL_CONNECTION) {
    throw 'Set TX02_SQL_CONNECTION to the development SQL database outside Git.'
}
$managementUri = [Uri]$ManagementUrl
if ($managementUri.Scheme -ne 'https' -and $managementUri.Host -notin @('localhost', '127.0.0.1', '::1')) {
    throw 'Use HTTPS for a non-local RabbitMQ management endpoint.'
}

$pair = '{0}:{1}' -f $env:TX02_RABBIT_USER, $env:TX02_RABBIT_PASSWORD
$token = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($pair))
$uri = '{0}/api/nodes' -f $ManagementUrl.TrimEnd('/')
$response = Invoke-RestMethod -Uri $uri -Headers @{ Authorization = "Basic $token" } -TimeoutSec 10
$nodes = @($response.GetEnumerator())
$running = @($nodes | Where-Object running)
$hosts = @($running | ForEach-Object {
    $parts = $_.name -split '@', 2
    if ($parts.Count -eq 2) { $parts[1].ToLowerInvariant() }
} | Sort-Object -Unique)

$builder = [System.Data.SqlClient.SqlConnectionStringBuilder]::new($env:TX02_SQL_CONNECTION)
if ($builder.InitialCatalog -ne 'SmsGatewayDB') {
    throw 'The SQL preflight requires the SmsGatewayDB development database.'
}
$sql = [System.Data.SqlClient.SqlConnection]::new($env:TX02_SQL_CONNECTION)
try {
    $sql.Open()
    $command = $sql.CreateCommand()
    $command.CommandText = @'
SELECT CAST(SERVERPROPERTY('MachineName') AS nvarchar(128)),
       DB_NAME(),
       CASE WHEN OBJECT_ID('integration.StreamRelayBudgets', 'U') IS NOT NULL
                 AND OBJECT_ID('integration.OutboxEvents', 'U') IS NOT NULL
            THEN 1 ELSE 0 END;
'@
    $reader = $command.ExecuteReader()
    try {
        if (-not $reader.Read()) { throw 'SQL preflight returned no row.' }
        $sqlHost = $reader.GetString(0)
        $sqlDatabase = $reader.GetString(1)
        $sqlSchemaReady = $reader.GetInt32(2) -eq 1
    } finally { $reader.Dispose() }
} finally { $sql.Dispose() }

$topologyReady = $running.Count -ge $RequiredIndependentHosts -and
    $hosts.Count -ge $RequiredIndependentHosts -and $sqlSchemaReady

[pscustomobject]@{
    ManagementUrl = $ManagementUrl
    RunningNodes = $running.Count
    DistinctNodeHosts = $hosts.Count
    NodeNames = @($running | ForEach-Object name)
    HostNames = $hosts
    RequiredIndependentHosts = $RequiredIndependentHosts
    SqlHost = $sqlHost
    SqlDatabase = $sqlDatabase
    SqlSchemaReady = $sqlSchemaReady
    TopologyReady = $topologyReady
} | ConvertTo-Json -Depth 4

if (-not $topologyReady) {
    exit 2
}
