"""Local single-attempt synthetic validation for one configured gateway model."""

import argparse
import getpass
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from azworxquant.v6.ai_gateway import AIGateway, AttemptError, load_registry
from azworxquant.v6.runtime import _extract_dev_evidence, build_fixture_ledger


def run_smoke(gateway, provider, model, *, endpoint_authorized, cost_authorized):
    if endpoint_authorized is not True or cost_authorized is not True:
        raise AttemptError("endpoint_and_cost_authorization_required")
    with TemporaryDirectory() as tmp:
        ledger = Path(tmp) / "ledger.sqlite"
        seeded = build_fixture_ledger(ledger, engine_mode="stdlib-reference")
        observation = seeded["runs"]["S1:window-a:dev"]
        dataset = seeded["dataset_sha256"]
        gateway.register_development_observation(observation, dataset, _extract_dev_evidence(ledger, observation))
        return gateway.smoke(provider, model, {
            "experiment_id": observation, "dataset": dataset,
            "synthetic_authorized": True, "provenance_source": "approved-synthetic-fixture",
        }, endpoint_authorized=endpoint_authorized, cost_authorized=cost_authorized)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--provider", required=True)
    parser.add_argument("--model", required=True)
    parser.add_argument("--authorize-endpoint", action="store_true")
    parser.add_argument("--authorize-cost", action="store_true")
    parser.add_argument("--prompt-key", action="store_true")
    args = parser.parse_args()
    if not (args.authorize_endpoint and args.authorize_cost):
        parser.error("confirm the configured endpoint and cost with both authorization flags")
    try:
        registry = load_registry(args.config)
        profile = registry.providers[args.provider]
        if args.model not in profile.models or not profile.enabled or registry.mode == "offline":
            parser.error("enable the selected profile and allowlist the model in a non-offline mode")
    except (ValueError, KeyError, TypeError, OSError):
        parser.error("check the v2 configuration file and selected provider")
    secret = {}
    if args.prompt_key:
        import sys
        if not sys.stdin.isatty():
            parser.error("hidden prompt requires an interactive terminal")
        secret[profile.api_key_env_var] = getpass.getpass("Provider API key: ")
    with patch.dict(os.environ, secret):
        gateway = AIGateway(registry, paid_authorized=args.authorize_cost)
    try:
        result = run_smoke(gateway, args.provider, args.model,
                           endpoint_authorized=args.authorize_endpoint, cost_authorized=args.authorize_cost)
    except AttemptError as exc:
        print(json.dumps({"status": "blocked-or-failed", "reason": str(exc),
                          "attempts": gateway.usage_report()["events"],
                          "action": "Check the selected profile, approval, credentials, allowance, and response contract."}))
        raise SystemExit(1) from None
    print(json.dumps({"status": "success", **result}, indent=2))


if __name__ == "__main__":
    main()
