<#
.SYNOPSIS
    AzworxQuant V6.1 local operator launcher for Windows PowerShell 5.1+.
.DESCRIPTION
    Verifies Python 3.13 and reviewed dependencies, runs the unified research
    runtime to generate persistent external artifacts (ledger, registry, memory,
    Obsidian vault, summary, and static dashboard HTML), and optionally opens
    the dashboard in the default browser. Secrets stay in environment variables
    outside the repository and browser HTML.
#>
param(
    [string]$OutputDir = (Join-Path $env:LOCALAPPDATA "AzworxQuant\v6_operator"),
    [string]$ProviderConfig = "configs\ai_provider.example.json",
    [ValidateSet("auto", "nautilus", "stdlib-reference")]
    [string]$Engine = "auto",
    [switch]$DiscoverModels,
    [switch]$TestConnection,
    [switch]$OpenDashboard
)

$ErrorActionPreference = "Stop"

$pyCmd = "python"
if (Get-Command py -ErrorAction SilentlyContinue) {
    $py313 = & py -3.13 -c "import sys; print(sys.executable)" 2>$null
    if ($LASTEXITCODE -eq 0 -and $py313) {
        $pyCmd = $py313.Trim()
    }
}

Write-Host "Using Python: $pyCmd"
& $pyCmd -c "import sys; assert sys.version_info[:2] == (3, 13), f'Expected Python 3.13, got {sys.version}'"
if ($LASTEXITCODE -ne 0) { throw "Python 3.13 is required." }

& $pyCmd -c "import networkx, psutil; print('Reviewed intelligence deps OK')"
if ($LASTEXITCODE -ne 0) { throw "Missing reviewed intelligence dependencies (requirements-v6-intelligence.txt)." }

if ($DiscoverModels) {
    & $pyCmd -m azworxquant.v6.runtime --provider-config $ProviderConfig --discover-models
    exit $LASTEXITCODE
}

if ($TestConnection) {
    & $pyCmd -m azworxquant.v6.runtime --provider-config $ProviderConfig --test-connection
    exit $LASTEXITCODE
}

New-Item -ItemType Directory -Force -Path $OutputDir | Out-Null
$bundlePath = Join-Path $OutputDir "lightweight-charts.standalone.production.js"
$licensePath = Join-Path $OutputDir "lightweight-charts.LICENSE"

if (-not (Test-Path $bundlePath)) {
    Invoke-WebRequest -Uri "https://unpkg.com/lightweight-charts@5.3.0/dist/lightweight-charts.standalone.production.js" -OutFile $bundlePath
}
if (-not (Test-Path $licensePath)) {
    Invoke-WebRequest -Uri "https://unpkg.com/lightweight-charts@5.3.0/LICENSE" -OutFile $licensePath
}

& $pyCmd -m azworxquant.v6.runtime `
    --output-dir $OutputDir `
    --provider-config $ProviderConfig `
    --engine $Engine `
    --bundle $bundlePath `
    --license $licensePath

if ($LASTEXITCODE -ne 0) { throw "Research runtime failed." }

$dashPath = Join-Path $OutputDir "dashboard.html"
if ($OpenDashboard -and (Test-Path $dashPath)) {
    Start-Process $dashPath
}
