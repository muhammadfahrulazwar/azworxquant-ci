"""Fail-closed scope config. No execution capability in this release."""
from pathlib import Path
import os
import tomllib

EXPECTED = {
    "mode": "paper", "venue": "binance_vision", "symbol": "BTC_USDT",
    "timeframe": "1h", "leverage": 1, "allow_short": False,
    "live_enabled": False, "llm_execution": False, "paid_services": False,
}


def load_config(path: Path) -> dict:
    with path.open("rb") as f:
        cfg = tomllib.load(f)
    if set(cfg) != set(EXPECTED):
        raise ValueError("Missing or unsupported configuration fields")
    for key, expected in EXPECTED.items():
        if type(cfg[key]) is not type(expected) or cfg[key] != expected:
            raise ValueError(f"Unsupported scope: {key}")
    if os.environ.get("AQ_MODE", "paper") != "paper":
        raise ValueError("Non-paper runtime forbidden")
    return cfg
