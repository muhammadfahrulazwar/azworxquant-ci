"""Run a seven-role gateway demo with an in-process transport and synthetic fixture."""

import argparse
import json
import os
from pathlib import Path
from unittest.mock import patch

from azworxquant.v6.ai_gateway import AIGateway, parse_registry
from azworxquant.v6.learning import _validate_external_path
from azworxquant.v6.runtime import build_fixture_ledger, run_research_pipeline


def run_demo(root, *, bundle=None, license_text=None):
    _validate_external_path(root)
    root.mkdir(parents=True, exist_ok=True)
    example = Path(__file__).resolve().parents[1] / "configs" / "ai_gateway.example.json"
    config = json.loads(example.read_text(encoding="utf-8"))
    config["mode"] = "free-only"
    credentials = {}
    for p in config["providers"]:
        p["enabled"] = True
        p["models"][p["default_model"]]["tier"] = "free"
        credentials[p["api_key_env_var"]] = f"MOCK-ONLY-CREDENTIAL-{p['id']}"

    def mock(profile, path, key, body):
        if key != credentials[profile.api_key_env_var] or path != "/chat/completions":
            raise ValueError("mock route mismatch")
        request = json.loads(body)
        return json.dumps({
            "model": request["model"],
            "choices": [{"finish_reason": "stop", "message": {"content": json.dumps({
                "summary": "Mock research opinion from an approved synthetic observation.",
                "limits_mutable": False,
            })}}],
            "usage": {"total_tokens": 125},
        }).encode()

    with patch.dict(os.environ, credentials):
        gateway = AIGateway(parse_registry(config), transport=mock)
        ledger = root / "ledger.sqlite"
        runs = build_fixture_ledger(ledger, engine_mode="stdlib-reference")["runs"]
        return run_research_pipeline(
            ledger_path=ledger, registry_path=root / "registry.sqlite", memory_path=root / "memory.sqlite",
            vault_dir=root / "vault", summary_out=root / "research_summary.md",
            cycles=[{"champion_id": runs["S0:window-a:holdout"],
                     "challenger_id": runs["S1:window-a:holdout"], "observation_id": runs["S1:window-a:dev"]}],
            provider=gateway, async_council=True, max_workers=7,
            dashboard_out=root / "dashboard.html" if bundle is not None and license_text is not None else None,
            bundle_bytes=bundle, license_bytes=license_text,
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--bundle", type=Path)
    parser.add_argument("--license", type=Path)
    args = parser.parse_args()
    if bool(args.bundle) != bool(args.license):
        parser.error("--bundle and --license must be supplied together")
    result = run_demo(args.output_dir.resolve(),
                      bundle=args.bundle.read_bytes() if args.bundle else None,
                      license_text=args.license.read_bytes() if args.license else None)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
