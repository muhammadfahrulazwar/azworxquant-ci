"""Read-only projections of sealed synthetic artifacts for the local terminal."""

from importlib.metadata import PackageNotFoundError, version
import math
import os
import re

from azworxquant.market_data.core import checksum
from azworxquant.v6.ai_gateway import load_registry
from azworxquant.v6.ai_provider import APPROVED_SYNTHETIC_FIXTURE_HASHES
from azworxquant.v6.analytical_store import read_manifest
from azworxquant.v6.council import verified_experiments
from azworxquant.v6.forecast_lab import read_benchmark
from azworxquant.v6.learning import verified_council_runs
from azworxquant.v6.ledger import read_completed
from azworxquant.v6.prediction import verified_predictions
from azworxquant.v6.runtime import DEFAULT_FIXTURE
from azworxquant.v6.terminal_jobs import open_readonly, safe_file

SHA = re.compile(r"[a-f0-9]{64}")


def installed(package):
    try:
        return version(package)
    except PackageNotFoundError:
        return None


def text(value, limit=200):
    if not isinstance(value, str):
        return ""
    return "".join(c for c in value if c.isprintable())[:limit]


def metric(value):
    if type(value) in (int, float) and abs(value) <= 1e12 and math.isfinite(value):
        return value
    if isinstance(value, str) and re.fullmatch(r"-?\d{1,12}(?:\.\d{1,12})?", value):
        return value
    return None


def checked_ids(rows, limit):
    return [value for (value,) in rows.fetchmany(limit) if isinstance(value, str) and SHA.fullmatch(value)]


def dataset():
    from azworxquant.v6.quotes import parse_fixture
    raw = DEFAULT_FIXTURE.read_bytes()
    key = checksum(raw)
    if key not in APPROVED_SYNTHETIC_FIXTURE_HASHES:
        raise ValueError("fixture integrity failed")
    ticks = parse_fixture(raw)
    return {"id": "xauusd-fixture", "sha256": key, "rows": len(ticks), "symbol": "XAU/USD",
            "scope": "synthetic", "partitions": ["development", "holdout"],
            "visible_partition": "development"}


def simulations(root):
    if not (root / "simulation.sqlite").exists():
        return []
    results = []
    with open_readonly(root, "simulation.sqlite") as db:
        for key in checked_ids(db.execute("SELECT id FROM simulation_run ORDER BY id"), 96):
            manifest, evidence = read_completed(db, key)
            provenance = manifest.get("dataset", {}).get("sha256")
            replay = evidence.get("replay", {})
            if (provenance not in APPROVED_SYNTHETIC_FIXTURE_HASHES or manifest.get("partition") != "development"
                    or manifest.get("configuration", {}).get("synthetic") is not True
                    or replay.get("synthetic") is not True):
                continue
            results.append({
                "id": key, "dataset_sha256": provenance, "partition": "development",
                "strategy": text(manifest.get("strategy"), 4), "engine": text(manifest.get("engine"), 80),
                "split": text(manifest.get("split"), 32), "execution_mode": "synthetic",
                "metrics": {k: metric(evidence.get("metrics", {}).get(k)) for k in
                            ("net_pnl_usd", "drawdown_usd", "closed_trades", "rejections")},
                "equity": [{"utc": text(p.get("utc"), 40), "equity": metric(p.get("equity")),
                            "drawdown": metric(p.get("drawdown"))} for p in evidence.get("equity", [])[:512]],
                "fills": [{"utc": text(p.get("utc"), 40), "side": text(p.get("side"), 8),
                           "price": metric(p.get("price"))} for p in replay.get("fills", [])[:128]],
                "denials": [{"utc": text(p.get("signal_utc"), 40), "reason": text(p.get("denial"), 80)}
                            for p in replay.get("orders", [])[:128] if p.get("status") == "denied"],
            })
    return results


def council(root, allowed_development):
    if not (root / "experiments.sqlite").exists() or not (root / "memory.sqlite").exists():
        return [], []
    experiments = {}
    with open_readonly(root, "experiments.sqlite") as db:
        for record in verified_experiments(db):
            observe = record.get("observe", {})
            run_id = observe.get("run")
            if run_id not in allowed_development:
                continue
            experiments[record["id"]] = {
                "id": record["id"], "observation_id": run_id,
                "strategy": text(record["propose"]["strategy_candidate"], 4),
                "status": text(record["propose"]["status"], 32),
                "created_utc": text(record.get("created_utc"), 48),
                "structures": metric(observe.get("structures")),
                "resolved_forecasts": metric(observe.get("prediction", {}).get("resolved")),
            }
    # Pre-check companion files before calling the existing verified read-only memory loader.
    with open_readonly(root, "memory.sqlite"):
        verified = verified_council_runs(safe_file(root, "memory.sqlite"))
    result = []
    for run in verified:
        if run["experiment_id"] not in experiments:
            continue
        if not experiments[run["experiment_id"]]["created_utc"]:
            experiments[run["experiment_id"]]["created_utc"] = text(run.get("created_utc"), 48)
        opinions = []
        for opinion in run["opinions"][:7]:
            mode = text(opinion.get("execution_mode"), 32)
            opinions.append({
                "role": text(opinion.get("role"), 40), "mode": mode,
                "model": text(opinion.get("returned_model"), 128),
                "latency_ms": metric(opinion.get("latency_ms")),
                "tokens": 0 if mode.startswith("deterministic") else metric(opinion.get("total_tokens")),
                "error": text(opinion.get("fallback_reason"), 80) if mode.startswith("deterministic") else "",
                "summary": text(opinion.get("summary"), 300) if mode.startswith("deterministic") else "",
            })
        result.append({"id": run["council_run_id"], "experiment_id": run["experiment_id"],
                       "created_utc": text(run["created_utc"], 48), "opinions": opinions})
    return list(experiments.values())[:64], result[:64]


def forecasts(root):
    if not (root / "forecast.sqlite").exists():
        return []
    result = []
    with open_readonly(root, "forecast.sqlite") as db:
        for key in checked_ids(db.execute("SELECT id FROM forecast_lab_runs ORDER BY id"), 24):
            report = read_benchmark(db, key)
            if report["partition"] != "development":
                continue
            rows = verified_predictions(db, key)
            points = []
            for forecast, _, outcome in rows:
                if forecast["partition"] != "development" or forecast.get("synthetic") is not True:
                    raise ValueError("unexpected forecast provenance")
                if forecast.get("failure") or len(points) >= 500:
                    continue
                points.append({"model": text(forecast["model"], 128), "scenario": text(forecast["scenario"], 40),
                               "target": text(forecast["target_start_utc"], 48), "point": metric(forecast["prediction"]),
                               "actual": metric(outcome.get("close")) if outcome else None})
            result.append({
                "id": key, "horizon": report["horizon_minutes"], "eligible": report["eligible_origins"],
                "matched": report["matched_origins"], "statistic": text(report["point_statistic"], 12),
                "models": [{
                    "model": text(m["model"], 128), "provider": text(m["provider"], 128),
                    "mode": text(m["mode"], 16), "matched": m["matched"],
                    "metrics": {k: metric((m["metrics"] or {}).get(k)) for k in ("mae", "rmse", "direction_accuracy")},
                    "coverage": metric(m.get("interval_coverage")), "latency_ms": metric(m.get("warm_inference_mean_ms")),
                    "unavailable": bool(m.get("unavailable")),
                } for m in report["models"][:6]], "points": points,
            })
    return result


def analytics(root, key):
    if root is None or key is None:
        return []
    from tools.run_mission17_lab import read_benchmark as read_analytics

    report = read_analytics(safe_file(root, "benchmark-" + key + ".json", limit=256 * 1024))
    result = []
    for d in report["measurements"][:4]:
        manifest_id = d["manifest_sha256"]
        _, manifest = read_manifest(root, manifest_id)
        if (manifest["rows"] != d["rows"] or manifest["logical_sha256"] != d["logical_sha256"]
                or manifest["quality"] != d["quality"]):
            raise ValueError("data engine benchmark provenance mismatch")
        result.append({
            "rows": d["rows"], "manifest": manifest_id, "logical_sha256": d["logical_sha256"],
            "parity": d["parity"] is True, "bytes": d["parquet_bytes"],
            "compression": metric(d["compression_ratio"]), "quality": manifest["quality"],
            "backends": [{
                "backend": text(b["backend"], 16), "aggregation_s": metric(b["aggregation_seconds"]["median"]),
                "query_s": metric(b["query_seconds"]["median"]), "throughput": metric(b["rows_per_second"]),
                "rss_bytes": metric(b["peak_rss_bytes"]),
            } for b in d["backends"][:3]],
        })
    return result


def providers(config_path, *, session_secrets=None):
    registry = load_registry(config_path)
    session_secrets = session_secrets or {}
    keys = {p.id: session_secrets.get(p.id) or os.environ.get(p.api_key_env_var, "")
            for p in registry.providers.values()}
    summary = {
        "mode": registry.mode, "terminal_inference": "offline-only", "session_limits": vars(registry.limits),
        "profiles": [{
            "id": p.id, "name": p.display_name, "protocol": p.protocol, "enabled": p.enabled,
            "endpoint": p.api_base_url, "capabilities": p.capabilities, "models": list(p.models),
            "aliases": dict(p.model_aliases), "credential_configured": bool(keys[p.id].strip()),
            "reservation_headroom_tokens": p.reservation_headroom_tokens,
            "timeout_seconds": p.timeout_seconds,
            "max_output_tokens": p.max_output_tokens,
            "proposal_max_output_tokens": p.proposal_max_output_tokens or p.max_output_tokens,
            "output_token_parameter": p.output_token_parameter,
            "limits": vars(p.limits), "fallback": "configured eligible routes or deterministic",
        } for p in registry.providers.values()],
        "routes": {role: [vars(route) for route in chain] for role, chain in registry.routes.items()},
    }

    def scrub(value):
        if isinstance(value, str):
            for key in keys.values():
                if key and key in value:
                    value = value.replace(key, "[redacted]")
            return value
        if isinstance(value, dict):
            return {scrub(k): scrub(v) for k, v in value.items()}
        if isinstance(value, (list, tuple)):
            return [scrub(v) for v in value]
        return value

    return scrub(summary)
