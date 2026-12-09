<#
.SYNOPSIS
Interactive Stage B smoke test launcher using the trusted TerminalBroker.
Prompts for API base URL (optional override), pricing confirmation, and hidden
API key, automatically resolves the gateway-supported routing model, executes
exactly one structured-output inference attempt, and clears the credential.
#>
[CmdletBinding()]
param(
    [string]$Endpoint = "http://127.0.0.1:20128/v1",
    [string]$Model = "",
    [int]$MaxOutputTokens = 2048,
    [int]$TotalTokenBudget = 4096,
    [string]$PricingConfirm = "",
    [System.Security.SecureString]$ApiKey = $null
)

$ErrorActionPreference = "Stop"

Write-Host "=== AzworxQuant Stage B Bounded Smoke Test ===" -ForegroundColor Cyan
Write-Host "Endpoint : $Endpoint"
Write-Host "Model    : $(if ($Model) { $Model } else { '<auto-resolve from gateway>' })"
Write-Host "Limits   : 1 attempt, $MaxOutputTokens max output tokens, $TotalTokenBudget total tokens, no retries/fallback"

if ([string]::IsNullOrWhiteSpace($PricingConfirm)) {
    $PricingConfirm = Read-Host "Confirm verified pricing tier (free/paid) and cost budget in USD (e.g. 'free 0')"
}
if ([string]::IsNullOrWhiteSpace($PricingConfirm)) {
    throw "Pricing confirmation is required. Aborting."
}
$parts = $PricingConfirm.Trim().Split(" ", [System.StringSplitOptions]::RemoveEmptyEntries)
$tier = $parts[0].ToLowerInvariant()
if ($tier -notin @("free", "paid")) {
    throw "Pricing tier must be 'free' or 'paid'. Aborting."
}
$costUsd = if ($parts.Count -ge 2) { [decimal]$parts[1] } else { [decimal]0 }
$costNanoUsd = [int64]($costUsd * 1000000000)

$secureKey = if ($null -ne $ApiKey) { $ApiKey } else { Read-Host "Enter gateway API key (hidden)" -AsSecureString }
$bstr = [System.Runtime.InteropServices.Marshal]::SecureStringToBSTR($secureKey)
$pyFile = $null
try {
    $plainKey = [System.Runtime.InteropServices.Marshal]::PtrToStringBSTR($bstr)
    if ([string]::IsNullOrWhiteSpace($plainKey)) {
        throw "Empty API key. Aborting."
    }
    $env:AQ_STAGE_B_KEY = $plainKey
    $env:AQ_STAGE_B_ENDPOINT = $Endpoint
    $env:AQ_STAGE_B_MODEL = $Model
    $env:AQ_STAGE_B_TIER = $tier
    $env:AQ_STAGE_B_COST_NANO = "$costNanoUsd"
    $env:AQ_STAGE_B_MAX_OUT = "$MaxOutputTokens"
    $env:AQ_STAGE_B_MAX_TOK = "$TotalTokenBudget"

    $pyCode = @'
from contextlib import closing
import json, os, sqlite3, tempfile, time
from pathlib import Path
from azworxquant.v6.ai_gateway import strict_json
from azworxquant.v6.terminal_broker import TerminalBroker, build_gateway_config, test_gateway_connection

endpoint = os.environ["AQ_STAGE_B_ENDPOINT"].rstrip("/")
model = os.environ.get("AQ_STAGE_B_MODEL", "").strip()
tier = os.environ["AQ_STAGE_B_TIER"]
cost_nano = int(os.environ["AQ_STAGE_B_COST_NANO"])
max_out = int(os.environ["AQ_STAGE_B_MAX_OUT"])
max_tok = int(os.environ["AQ_STAGE_B_MAX_TOK"])
secret = os.environ["AQ_STAGE_B_KEY"]

if not model:
    conn = test_gateway_connection(endpoint, secret)
    if not conn.get("ok"):
        raise RuntimeError(f"{conn.get('error')}: {conn.get('message')}")
    model = conn.get("resolved_model")
    if not model:
        raise RuntimeError("Gateway did not advertise an automatic routing model; pass -Model explicitly.")

config = build_gateway_config(
    endpoint,
    model,
    tier=tier,
    max_output_tokens=max_out,
    total_token_budget=max_tok,
    cost_nano_usd=cost_nano,
    api_key_env_var="AQ_STAGE_B_KEY",
    provider_id="gateway",
    display_name="Configured Gateway",
)

with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp)
    config_path = root / "gateway.json"
    config_path.write_text(json.dumps(config, indent=2), encoding="utf-8")
    work = root / "stage_b_job"
    work.mkdir(parents=True, exist_ok=True)

    broker = TerminalBroker(config_path, {"gateway": secret}, paid_authorized=(tier == "paid"))
    session_cfg = {
        "mode": "configured-external",
        "external_authorized": True,
        "paid_authorized": (tier == "paid"),
        "request_budget": 1,
        "provider_request_budget": 1,
        "token_budget": max_tok,
        "cost_budget": cost_nano,
    }
    body = json.dumps({
        "model": model,
        "max_tokens": max_out,
        "response_format": {"type": "json_object"},
        "messages": [
            {"role": "system", "content": "Return a JSON object with key 'status' set to 'ok' and 'synthetic' set to true."},
            {"role": "user", "content": "Synthetic development smoke test. Respond with JSON only."},
        ],
    }).encode("utf-8")

    t0 = time.monotonic()
    raw = broker("gateway", "/chat/completions", body, session_cfg=session_cfg, work=work, cycle=1)
    latency = round(time.monotonic() - t0, 3)

    with closing(sqlite3.connect(root / "jobs.sqlite")) as db:
        reserved_cost = db.execute(
            "SELECT coalesce(sum(cost), 0) FROM broker_reservations WHERE job_id=?",
            (work.name,),
        ).fetchone()[0]

resp = strict_json(raw)
choice = resp["choices"][0]
returned_model = resp.get("model")
finish_reason = choice.get("finish_reason")
content = choice["message"]["content"]
parsed = strict_json(content.encode("utf-8"))
contract_valid = (
    isinstance(parsed, dict)
    and parsed.get("status") == "ok"
    and parsed.get("synthetic") is True
)
if not contract_valid:
    raise ValueError(f"Structured output contract mismatch: {parsed!r}")

print(json.dumps({
    "execution_mode": "external-mock" if broker.mock else "external-ai",
    "requested_model": model,
    "returned_model": returned_model,
    "finish_reason": finish_reason,
    "latency_seconds": latency,
    "usage": resp.get("usage"),
    "reserved_cost_nano_usd": reserved_cost,
    "actual_billed_nano_usd": None,
    "structured_output_valid": contract_valid,
    "parsed": parsed,
}, indent=2))
'@

    $env:PYTHONPATH = (Get-Location).Path
    $pyFile = [System.IO.Path]::Combine([System.IO.Path]::GetTempPath(), "aq_stage_b_" + [guid]::NewGuid().ToString("N") + ".py")
    Set-Content -Path $pyFile -Value $pyCode -Encoding UTF8
    $TerminalPython = $env:AQ_TERMINAL_PYTHON
    if (-not $TerminalPython) {
        $TerminalPython = Join-Path $PSScriptRoot "..\.venv\Scripts\python.exe"
        if (-not (Test-Path -LiteralPath $TerminalPython)) { $TerminalPython = "python" }
    }
    & $TerminalPython $pyFile
    if ($LASTEXITCODE -ne 0) {
        throw "Stage B Python runner failed with exit code $LASTEXITCODE"
    }
}
finally {
    if ($pyFile -and (Test-Path $pyFile)) {
        Remove-Item $pyFile -Force -ErrorAction SilentlyContinue
    }
    if ($bstr -ne [IntPtr]::Zero) {
        [System.Runtime.InteropServices.Marshal]::ZeroFreeBSTR($bstr)
    }
    Remove-Item Env:AQ_STAGE_B_KEY -ErrorAction SilentlyContinue
    Remove-Item Env:AQ_STAGE_B_ENDPOINT -ErrorAction SilentlyContinue
    Remove-Item Env:AQ_STAGE_B_MODEL -ErrorAction SilentlyContinue
    Remove-Item Env:AQ_STAGE_B_TIER -ErrorAction SilentlyContinue
    Remove-Item Env:AQ_STAGE_B_COST_NANO -ErrorAction SilentlyContinue
    Remove-Item Env:AQ_STAGE_B_MAX_OUT -ErrorAction SilentlyContinue
    Remove-Item Env:AQ_STAGE_B_MAX_TOK -ErrorAction SilentlyContinue
    Remove-Item Env:PYTHONPATH -ErrorAction SilentlyContinue
}
