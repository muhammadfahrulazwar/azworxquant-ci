"""One authorized remote numerical inference on an approved synthetic window."""

import argparse
import getpass
import json
import os
from pathlib import Path
import sys
from unittest.mock import patch

from azworxquant.v6.ai_gateway import AIGateway, AttemptError, load_registry
from azworxquant.v6.forecast_data import ForecastRequest, series_digest, synthetic_series


def run_smoke(gateway, provider, model, *, endpoint_authorized, cost_authorized, mode="remote"):
    if endpoint_authorized is not True or cost_authorized is not True:
        raise AttemptError("endpoint_and_cost_authorization_required")
    profile = gateway.config.providers[provider]
    if not profile.enabled or "forecast" not in profile.capabilities or model not in profile.models:
        raise AttemptError("forecast_profile_mismatch")
    rows = synthetic_series("trend", "development")
    window = rows[:min(8, profile.forecast_context)]
    request = ForecastRequest(provider, model, "trend", "development", series_digest(rows), window,
                              window[-1].available_at, 1, profile.forecast_quantiles,
                              execution=mode, point_statistic=profile.forecast_point_statistic)
    if profile.models_path:
        gateway.discover_models(provider)
    values, meta = gateway.forecast(request)
    return {**meta, "points": values.points, "quantiles": values.quantiles}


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
        parser.error("endpoint and cost authorizations are required")
    try:
        registry = load_registry(args.config)
        profile = registry.providers[args.provider]
    except (OSError, KeyError, TypeError, ValueError):
        parser.error("invalid configuration or selected provider")
    credentials = {}
    if args.prompt_key:
        if not sys.stdin.isatty():
            parser.error("hidden prompt requires an interactive terminal")
        credentials[profile.api_key_env_var] = getpass.getpass("Forecast API key: ")
    with patch.dict(os.environ, credentials):
        gateway = AIGateway(registry, paid_authorized=args.authorize_cost)
    try:
        result = run_smoke(gateway, args.provider, args.model,
                           endpoint_authorized=args.authorize_endpoint, cost_authorized=args.authorize_cost)
    except (AttemptError, ValueError) as exc:
        print(json.dumps({"status": "blocked-or-failed", "reason": str(exc),
                          "attempts": gateway.usage_report()["events"]}))
        raise SystemExit(1) from None
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
