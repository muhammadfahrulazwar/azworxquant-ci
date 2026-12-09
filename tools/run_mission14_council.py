"""Interactive 7-role AI Research Council session runner for V6.1 Mission 14."""

import argparse
import getpass
import json
import os
from pathlib import Path
import sys
import urllib.request
import webbrowser

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from azworxquant.market_data.core import checksum
from azworxquant.v6.ai_provider import AIProviderConfig, UniversalAIProvider
from azworxquant.v6.dashboard import BUNDLE_SHA256, LICENSE_SHA256
from azworxquant.v6.runtime import build_fixture_ledger, run_research_pipeline

LWC_BUNDLE_URL = "https://unpkg.com/lightweight-charts@5.3.0/dist/lightweight-charts.standalone.production.js"
LWC_LICENSE_URL = "https://unpkg.com/lightweight-charts@5.3.0/LICENSE"


def _resolve_lwc_assets(
    root: Path,
    bundle_arg: Path | None,
    license_arg: Path | None,
) -> tuple[bytes, bytes]:
    bundle_path = bundle_arg or (
        Path(os.environ["AQ_LIGHTWEIGHT_BUNDLE"]) if os.environ.get("AQ_LIGHTWEIGHT_BUNDLE") else None
    )
    license_path = license_arg or (
        Path(os.environ["AQ_LIGHTWEIGHT_LICENSE"]) if os.environ.get("AQ_LIGHTWEIGHT_LICENSE") else None
    )
    lwc_dir = root / "lwc"
    if bundle_path is None:
        lwc_dir.mkdir(parents=True, exist_ok=True)
        bundle_path = lwc_dir / "lightweight-charts.standalone.production.js"
        if not bundle_path.exists():
            with urllib.request.urlopen(LWC_BUNDLE_URL, timeout=30) as resp:
                bundle_path.write_bytes(resp.read())
    if license_path is None:
        lwc_dir.mkdir(parents=True, exist_ok=True)
        license_path = lwc_dir / "LICENSE"
        if not license_path.exists():
            with urllib.request.urlopen(LWC_LICENSE_URL, timeout=30) as resp:
                license_path.write_bytes(resp.read())

    bundle_bytes = bundle_path.read_bytes()
    license_bytes = license_path.read_bytes()
    if checksum(bundle_bytes) != BUNDLE_SHA256:
        raise ValueError("Lightweight Charts bundle SHA-256 mismatch")
    if checksum(license_bytes) != LICENSE_SHA256:
        raise ValueError("Lightweight Charts LICENSE SHA-256 mismatch")
    return bundle_bytes, license_bytes


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--bundle", type=Path, default=None, help="Verified Lightweight Charts 5.3.0 JS bundle")
    parser.add_argument("--license", type=Path, default=None, help="Verified Lightweight Charts 5.3.0 LICENSE")
    parser.add_argument("--max-workers", type=int, default=1, help="Bounded worker count (default 1 = sequential)")
    parser.add_argument("--mock", action="store_true", help="Run end-to-end offline deterministic mock session")
    parser.add_argument("--no-open", action="store_true", help="Do not open dashboard.html in a browser")
    args = parser.parse_args(argv)

    root = args.output_dir.resolve()
    root.mkdir(parents=True, exist_ok=True)
    bundle_bytes, license_bytes = _resolve_lwc_assets(root, args.bundle, args.license)

    key = ""
    if not args.mock:
        key = getpass.getpass("Enter 9Router API key (hidden): ").strip()
        if not key:
            raise SystemExit("Aborted: empty API key")
        os.environ["AZWORX_AI_API_KEY"] = key

    try:
        if args.mock:
            cfg = AIProviderConfig(
                provider_name="offline-deterministic",
                external_inference_enabled=False,
                paid_usage_permitted=False,
                request_budget=0,
                max_retries=0,
            )
        else:
            cfg = AIProviderConfig(
                provider_name="9router",
                api_base_url="http://localhost:20128/v1",
                default_model="oc/deepseek-v4.1-flash-free",
                allowed_models=["oc/deepseek-v4.1-flash-free"],
                free_models=["oc/deepseek-v4.1-flash-free"],
                max_output_tokens=2048,
                max_total_tokens=32768,
                request_budget=7,
                timeout_seconds=60.0,
                max_retries=0,
                external_inference_enabled=True,
                paid_usage_permitted=False,
                use_json_response_format=True,
            )
        prov = UniversalAIProvider(cfg)
        ledger = root / "ledger.sqlite"
        seeded = build_fixture_ledger(ledger)
        runs = seeded["runs"]
        cycles = [
            {
                "champion_id": runs["S0:window-a:holdout"],
                "challenger_id": runs["S1:window-a:holdout"],
                "observation_id": runs["S1:window-a:dev"],
            }
        ]
        dashboard_path = root / "dashboard.html"
        summary = run_research_pipeline(
            ledger_path=ledger,
            registry_path=root / "registry.sqlite",
            memory_path=root / "memory.sqlite",
            vault_dir=root / "vault",
            cycles=cycles,
            dashboard_out=dashboard_path,
            summary_out=root / "research_summary.md",
            bundle_bytes=bundle_bytes,
            license_bytes=license_bytes,
            provider=prov,
            async_council=True,
            max_workers=max(1, min(args.max_workers, 7)),
        )
        print(json.dumps(summary, indent=2))
        if not args.no_open and dashboard_path.exists():
            webbrowser.open(dashboard_path.resolve().as_uri())
        return 0
    finally:
        if not args.mock:
            os.environ.pop("AZWORX_AI_API_KEY", None)
            key = ""


if __name__ == "__main__":
    raise SystemExit(main())
