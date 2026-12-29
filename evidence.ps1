$ErrorActionPreference = "Stop"
$log = Join-Path $env:RUNNER_TEMP 'results/events.jsonl'
if (!(Test-Path $log)) { Write-Host 'No probe process started.'; exit 0 }
$entries = @(Get-Content $log | ForEach-Object { $_ | ConvertFrom-Json })
$start = [DateTimeOffset]::FromUnixTimeSeconds([long][Math]::Floor($entries[0].ts)).LocalDateTime
$known = @($entries | ForEach-Object {
    $_.pid
    $_.launcher
    $_.kernel.pid
    $_.scan.pid
    $_.gateway.children
    $_.driver.children
} | Where-Object { $_ } | Sort-Object -Unique)
$crashEvents = @()
try {
  $records = @(Get-WinEvent -FilterHashtable @{LogName='Application'; Id=1000; StartTime=$start} -ErrorAction Stop)
} catch {
  if ($_.FullyQualifiedErrorId -notmatch 'NoMatchingEventsFound') { Write-Warning 'Application event log unavailable'; exit 0 }
  $records = @()
}
foreach ($e in $records) {
  if ($e.ProviderName -ne 'Application Error') { continue }
  $fields = @{}
  ([xml]$e.ToXml()).Event.EventData.Data | ForEach-Object { $fields[$_.Name] = $_.'#text' }
  if (!$fields.ProcessId) { continue }
  $target = if ($fields.ProcessId.StartsWith("0x")) { [Convert]::ToInt32($fields.ProcessId.Substring(2), 16) } else { [int]$fields.ProcessId }
  if ($target -in $known) {
    $crashEvents += [ordered]@{pid=$target;at=$e.TimeCreated.ToUniversalTime().ToString('o');image=$fields.AppName;module=$fields.ModuleName;version=$fields.ModuleVersion;exception=$fields.ExceptionCode;offset=$fields.FaultingOffset}
  }
}
$summary = [ordered]@{processes=$known;application_errors=$crashEvents}
$summary | ConvertTo-Json -Depth 5 | Tee-Object -FilePath (Join-Path $env:RUNNER_TEMP 'results/windows.json')
if ($crashEvents.Count) { throw 'Windows reported a matching native application error' }
