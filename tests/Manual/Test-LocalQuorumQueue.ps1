param([string] $ManagementUrl = 'http://127.0.0.1:15672')

$ErrorActionPreference = 'Stop'
if (-not $env:TX02_RABBIT_USER -or -not $env:TX02_RABBIT_PASSWORD) {
    throw 'Set TX02_RABBIT_USER and TX02_RABBIT_PASSWORD outside Git.'
}
$uri = [Uri]$ManagementUrl
if ($uri.Scheme -ne 'https' -and $uri.Host -notin @('localhost', '127.0.0.1', '::1')) {
    throw 'Use HTTPS for a non-local management endpoint.'
}
$pair = '{0}:{1}' -f $env:TX02_RABBIT_USER, $env:TX02_RABBIT_PASSWORD
$token = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($pair))
$headers = @{ Authorization = "Basic $token" }
$base = $ManagementUrl.TrimEnd('/') + '/api'
$name = 'smsgateway-local-quorum-' + [Guid]::NewGuid().ToString('N')
$queue = "$base/queues/%2F/$name"
try {
    Invoke-RestMethod -Uri $queue -Method Put -Headers $headers -ContentType 'application/json' -Body '{"durable":true,"auto_delete":false,"arguments":{"x-queue-type":"quorum"}}' | Out-Null
    $details = Invoke-RestMethod -Uri $queue -Headers $headers
    if ($details.type -ne 'quorum') { throw 'The test queue is not a quorum queue.' }
    $payload = [Guid]::NewGuid().ToString('N')
    $published = Invoke-RestMethod -Uri "$base/exchanges/%2F/amq.default/publish" -Method Post -Headers $headers -ContentType 'application/json' -Body (@{ properties=@{}; routing_key=$name; payload=$payload; payload_encoding='string' } | ConvertTo-Json -Compress)
    if (-not $published.routed) { throw 'The test message was not routed.' }
    $received = @()
    for ($attempt=0; $attempt -lt 20 -and $received.Count -eq 0; $attempt++) {
        $received = @(Invoke-RestMethod -Uri "$queue/get" -Method Post -Headers $headers -ContentType 'application/json' -Body '{"count":1,"ackmode":"ack_requeue_false","encoding":"auto","truncate":5000}')
        if ($received.Count -eq 0) { Start-Sleep -Milliseconds 100 }
    }
    if ($received.Count -ne 1 -or $received[0].payload -ne $payload) { throw 'The quorum queue did not return the exact message.' }
    [pscustomobject]@{ Result='PASS_LOCAL'; QueueType=$details.type; Node=$details.node; Routed=$published.routed; Received=1; Replicas='single-node only'; PublisherConfirm='not tested by management API' } | ConvertTo-Json -Compress
} finally {
    Invoke-RestMethod -Uri $queue -Method Delete -Headers $headers -ErrorAction SilentlyContinue | Out-Null
}
