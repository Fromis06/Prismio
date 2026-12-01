param([string]$BaseUrl = 'http://localhost:8090')
$ErrorActionPreference = 'Stop'
$headers = @{'X-Prismio-Stress' = '1'}
$compose = Join-Path $PSScriptRoot 'compose.yml'
function Get-Status { Invoke-RestMethod "$BaseUrl/api/status" }
function Wait-Suite {
    $deadline = (Get-Date).AddSeconds(90)
    do {
        Start-Sleep -Milliseconds 500
        $state = Get-Status
        if ($state.status -ne 'running') { return $state }
    } while ((Get-Date) -lt $deadline)
    Invoke-RestMethod "$BaseUrl/api/stop" -Method Post -Headers $headers | Out-Null
    throw 'Suite did not finish in 90 seconds'
}
function Assert-Clean {
    $source = docker compose -f $compose exec -T source psql -U stress -d stress -Atc "SELECT (to_regclass('public.prismio_stress_events') IS NULL)::int, (SELECT count(*) FROM pg_replication_slots WHERE slot_name='prismio_stress_slot'), (SELECT count(*) FROM pg_publication WHERE pubname='prismio_stress_pub');"
    if ($LASTEXITCODE -ne 0 -or $source.Trim() -ne '1|0|0') { throw "Source cleanup failed: $source" }
    $target = docker compose -f $compose exec -T target psql -U stress -d stress -Atc "SELECT (to_regclass('public.prismio_stress_events') IS NULL)::int;"
    if ($LASTEXITCODE -ne 0 -or $target.Trim() -ne '1') { throw "Target cleanup failed: $target" }
}
if ((Get-Status).status -eq 'running') { throw 'Wait for the existing suite to finish first.' }
$c = Get-Content (Join-Path $PSScriptRoot 'config.json') -Raw | ConvertFrom-Json
$c.events = @(1000)
$c.repetitions = 2
$c.sample_ms = 200
$c.cooldown_seconds = 0
Invoke-RestMethod "$BaseUrl/api/run" -Method Post -Headers $headers -ContentType application/json -Body ($c | ConvertTo-Json) | Out-Null
$r = Wait-Suite
if ($r.status -ne 'completed' -or $r.results.Count -ne 2 -or @($r.results | Where-Object { $_.status -ne 'passed' -or -not $_.verified }).Count -ne 0) { throw 'Repeated smoke test failed' }
foreach ($file in @('report.html','report.json','report.md','runs.csv')) {
    $response = Invoke-WebRequest "$BaseUrl/reports/$($r.id)/$file"
    if ($response.StatusCode -ne 200) { throw "Missing report: $file" }
}
Assert-Clean
Write-Host 'PASS: two repetitions, integrity, reports, cleanup'

$c.events = @(10000000)
$c.repetitions = 1
Invoke-RestMethod "$BaseUrl/api/run" -Method Post -Headers $headers -ContentType application/json -Body ($c | ConvertTo-Json) | Out-Null
Start-Sleep -Seconds 2
Invoke-RestMethod "$BaseUrl/api/stop" -Method Post -Headers $headers | Out-Null
$r = Wait-Suite
if ($r.status -ne 'cancelled') { throw 'Cancel was not recorded' }
Assert-Clean
Write-Host 'PASS: cancellation and cleanup'

$c.timeout_seconds = 10
Invoke-RestMethod "$BaseUrl/api/run" -Method Post -Headers $headers -ContentType application/json -Body ($c | ConvertTo-Json) | Out-Null
$r = Wait-Suite
if ($r.status -ne 'failed' -or $r.results[0].status -ne 'failed') { throw 'Timeout was not recorded' }
Assert-Clean
Write-Host 'PASS: timeout and cleanup'
