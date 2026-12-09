<#
.SYNOPSIS
    AzworxQuant V6.1 Windows Terminal Launcher.
.DESCRIPTION
    Launches the AzworxQuant FastAPI Research Terminal on loopback (127.0.0.1)
    with a persistent workspace outside the repository, offline-only by default.
    Use -AllowExternal to explicitly opt in to authorized external AI inference.
#>
param(
    [int]$Port = 8788,
    [string]$Workspace = (Join-Path $env:LOCALAPPDATA "AzworxQuant\terminal_workspace"),
    [string]$ProviderConfig = "",
    [string]$ResearchChronos = "",
    [switch]$AllowExternal,
    [switch]$AllowPaid,
    [switch]$NoBrowser
)

$ErrorActionPreference = 'Stop'
$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path

$TerminalPython = $env:AQ_TERMINAL_PYTHON
if (-not $TerminalPython) {
    $VenvPy = Join-Path $RepoRoot ".venv\Scripts\python.exe"
    if (Test-Path $VenvPy) {
        $TerminalPython = $VenvPy
    } elseif (Get-Command py -ErrorAction SilentlyContinue) {
        $Py313 = & py -3.13 -c "import sys; print(sys.executable)" 2>$null
        if ($LASTEXITCODE -eq 0 -and $Py313) { $TerminalPython = $Py313.Trim() }
    }
    if (-not $TerminalPython) { $TerminalPython = 'python' }
}

& $TerminalPython -c "import fastapi, uvicorn; print('Terminal deps OK')" 2>$null
if ($LASTEXITCODE -ne 0) {
    Write-Error "Missing Terminal dependencies (fastapi, uvicorn) in $TerminalPython. Install requirements-v6-terminal.txt."
    exit 1
}

# Detect already running instance on loopback port
$Existing = Get-NetTCPConnection -LocalAddress 127.0.0.1 -LocalPort $Port -State Listen -ErrorAction SilentlyContinue
if ($Existing) {
    Write-Warning "AzworxQuant Terminal appears to be already running on http://127.0.0.1:$Port (PID: $($Existing.OwningProcess))."
    exit 1
}

New-Item -ItemType Directory -Force -Path $Workspace | Out-Null

$ArgsList = @("-m", "azworxquant.v6.terminal", "--workspace", $Workspace, "--port", "$Port")
if ($NoBrowser) { $ArgsList += "--no-browser" }
if ($ProviderConfig) { $ArgsList += @("--provider-config", $ProviderConfig) }
if ($ResearchChronos) { $ArgsList += @("--research-chronos", $ResearchChronos) }
if ($AllowExternal) { $ArgsList += "--allow-external" }
if ($AllowPaid) { $ArgsList += "--allow-paid" }

$AssetDir = Join-Path $env:LOCALAPPDATA "AzworxQuant\v6_operator"
$BundlePath = Join-Path $AssetDir "lightweight-charts.standalone.production.js"
$LicensePath = Join-Path $AssetDir "lightweight-charts.LICENSE"
if ((Test-Path $BundlePath) -and (Test-Path $LicensePath)) {
    $ArgsList += @("--bundle", $BundlePath, "--license", $LicensePath)
}

Push-Location $RepoRoot
try {
    & $TerminalPython @ArgsList
    $ExitCode = $LASTEXITCODE
} finally {
    Pop-Location
}
exit $ExitCode
