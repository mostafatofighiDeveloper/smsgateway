param(
    [string] $ManagementUrl = 'http://127.0.0.1:15672',
    [int] $RequiredIndependentHosts = 3
)

$ErrorActionPreference = 'Stop'
if (-not $env:TX02_RABBIT_USER -or -not $env:TX02_RABBIT_PASSWORD) {
    throw 'Set TX02_RABBIT_USER and TX02_RABBIT_PASSWORD outside Git.'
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

[pscustomobject]@{
    ManagementUrl = $ManagementUrl
    RunningNodes = $running.Count
    DistinctNodeHosts = $hosts.Count
    NodeNames = @($running | ForEach-Object name)
    HostNames = $hosts
    RequiredIndependentHosts = $RequiredIndependentHosts
    TopologyReady = $running.Count -ge $RequiredIndependentHosts -and $hosts.Count -ge $RequiredIndependentHosts
} | ConvertTo-Json -Depth 4

if ($running.Count -lt $RequiredIndependentHosts -or $hosts.Count -lt $RequiredIndependentHosts) {
    exit 2
}
