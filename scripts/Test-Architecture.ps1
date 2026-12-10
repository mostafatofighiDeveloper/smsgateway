$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
$allowed = @{ Domain=@(); Contracts=@(); Application=@('Domain'); Infrastructure=@('Application','Domain'); Api=@('Application','Infrastructure','Contracts','Domain'); Admin=@('Contracts') }
$graph = @{}
foreach ($name in $allowed.Keys) {
 [xml]$xml = Get-Content "$root/src/SmsGateway.$name/SmsGateway.$name.csproj"
 $graph[$name] = @($xml.SelectNodes('//ProjectReference') | ForEach-Object {
   $stem = [IO.Path]::GetFileNameWithoutExtension($_.Include)
   $stem -replace '^SmsGateway\.', ''
 })
}
function Visit($owner, $current, $path) {
 if ($current -in $path) { throw "Dependency cycle: $path -> $current" }
 foreach ($dependency in $graph[$current]) {
  if ($dependency -notin $allowed[$owner]) { throw "Forbidden dependency: $owner -> $dependency" }
  Visit $owner $dependency ($path + @($current))
 }
}
foreach ($name in $allowed.Keys) { Visit $name $name @() }
Write-Output 'PASS: six project dependency graphs, including transitive edges.'
