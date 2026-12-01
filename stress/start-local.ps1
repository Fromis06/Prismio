param(
    [Parameter(Mandatory = $true)][string]$SourceUrl,
    [Parameter(Mandatory = $true)][string]$TargetUrl,
    [ValidateRange(1024, 65535)][int]$Port = 8091
)
$ErrorActionPreference = 'Stop'
$previousSource = $env:SOURCE_URL
$previousTarget = $env:TARGET_URL
Push-Location (Split-Path $PSScriptRoot -Parent)
try {
    New-Item -ItemType Directory -Force (Join-Path $PSScriptRoot 'bin') | Out-Null
    $binary = Join-Path $PSScriptRoot 'bin/stress.exe'
    go build -o $binary ./stress
    if ($LASTEXITCODE -ne 0) { throw 'Build failed. Go 1.26.1 or newer is required.' }
    $env:SOURCE_URL = $SourceUrl
    $env:TARGET_URL = $TargetUrl
    Write-Host "Stress Lab local: http://localhost:$Port — Ctrl+C to stop. No Docker is used."
    & $binary -listen "127.0.0.1:$Port" -config (Join-Path $PSScriptRoot 'config.json') -reports (Join-Path $PSScriptRoot 'reports')
    if ($LASTEXITCODE -ne 0) { throw "Stress Lab exited with code $LASTEXITCODE" }
} finally {
    $env:SOURCE_URL = $previousSource
    $env:TARGET_URL = $previousTarget
    Pop-Location
}
