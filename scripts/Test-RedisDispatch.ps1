param([int]$Port = 16379, [string]$Image = 'mcr.microsoft.com/mirror/docker/library/redis:7.2')
$ErrorActionPreference = 'Stop'
if ($Port -lt 1024 -or $Port -gt 65535) { throw 'Invalid Redis test port.' }
$repo = Split-Path $PSScriptRoot -Parent
$project = Join-Path $repo 'tests/Manual/Tx03Hosted'
dotnet build $project -c Release -v:q
if ($LASTEXITCODE) { throw 'Test build failed.' }
$sql = (Get-Content "$repo/src/SmsGateway.Api/appsettings.Development.json" -Raw | ConvertFrom-Json).ConnectionStrings.SmsGateway
$name = 'tx03-' + [guid]::NewGuid().ToString('N')
$directory = New-Item -ItemType Directory -Path (Join-Path $env:TEMP $name)
$runs = @()
$id = docker run -d --name $name -p "127.0.0.1:${Port}:6379" $Image redis-server --save '' --appendonly no
if ($LASTEXITCODE) { throw 'Could not start isolated Redis.' }
try {
    if ((docker exec $id redis-cli ping) -ne 'PONG') { throw 'Redis unavailable.' }
    foreach ($index in 0..2) {
        $log = Join-Path $directory "$index.log"
        $process = Start-Process dotnet -ArgumentList "`"$project/bin/Release/net10.0/Tx03Hosted.dll`"" -PassThru -WindowStyle Hidden -Environment @{
            TX02_SQL_CONNECTION = $sql
            TX03_REDIS_TEST_PORT = "$Port"
            TX03_PROFILE_INDEX = "$index"
        } -RedirectStandardOutput $log -RedirectStandardError "$log.err"
        $runs += [pscustomobject]@{ Process = $process; Log = $log }
    }
    $warmup = [DateTime]::UtcNow.AddSeconds(3)
    do {
        Start-Sleep -Milliseconds 150
        $clients = @(docker exec $id redis-cli client list | Select-String 'cmd=eval(sha)? ')
    } until ($clients.Count -ge 3 -or [DateTime]::UtcNow -gt $warmup)
    if ($clients.Count -lt 3) { throw 'Expected three connected schedulers before outage.' }
    docker kill $id | Out-Null
    if ($LASTEXITCODE) { throw 'Outage injection failed.' }
    $deadline = [DateTime]::UtcNow.AddSeconds(25)
    foreach ($run in $runs) {
        while (!(Select-String -Path $run.Log -Pattern 'REDIS_OFFLINE_OK' -Quiet)) {
            if ($run.Process.HasExited -or [DateTime]::UtcNow -gt $deadline) { throw "Outage assertion failed: $($run.Log)" }
            Start-Sleep -Milliseconds 200
        }
    }
    docker start $id | Out-Null
    if ($LASTEXITCODE) { throw 'Redis restart failed.' }
    foreach ($run in $runs) {
        if (!$run.Process.WaitForExit(70000) -or $run.Process.ExitCode -ne 0) { throw "Recovery failed: $($run.Log)" }
        Get-Content $run.Log | Select-String '^REDIS_'
    }
} finally {
    foreach ($run in $runs) {
        if (!$run.Process.HasExited) { $run.Process.Kill($true) }
    }
    docker rm -fv $id | Out-Null
}
