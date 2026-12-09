"""Synthetic model comparisons backed by the existing sealed prediction journal."""

from dataclasses import dataclass
from datetime import datetime, timedelta
from itertools import combinations
import json
import math
from statistics import fmean
from time import perf_counter, process_time
from typing import Callable

from azworxquant.market_data.core import checksum
from azworxquant.v6.ai_gateway import AttemptError
from azworxquant.v6.forecast_data import (
    ForecastRequest, MINUTE, PARTITIONS, SCENARIOS, series_digest, synthetic_series, validate_values,
)
from azworxquant.v6.ledger import encode
from azworxquant.v6.prediction import (
    ensure_prediction_journal, read_sealed_prediction, seal_outcome, seal_prediction, verified_predictions,
)


@dataclass(frozen=True)
class Candidate:
    provider: str
    model: str
    mode: str
    predict: Callable
    revision: str | None = None
    point_statistic: str = "mean"
    quantiles: tuple = ()
    cold_start_ms: float | None = None
    unavailable: str | None = None
    binding: str | None = None

    def identity(self):
        return {field: getattr(self, field) for field in (
            "provider", "model", "mode", "revision", "point_statistic", "quantiles", "unavailable", "binding",
        )}


def baseline_candidates(statistic):
    def persistence(req):
        return validate_values(req, [req.window[-1].close] * req.horizon), {}

    def moving_average(req):
        return validate_values(req, [fmean(row.close for row in req.window)] * req.horizon), {}

    return (
        Candidate("builtin", "last-close", "statistical", persistence, "v1", statistic),
        Candidate("builtin", "moving-average", "statistical", moving_average, "v1", statistic),
    )



def gateway_candidate(gateway, provider_id, model, *, execution):
    """Select a configured numerical deployment for an explicitly authorized session."""
    profile = gateway.config.providers[provider_id]
    if "forecast" not in profile.capabilities or model not in profile.models or execution not in ("remote", "mock"):
        raise ValueError("invalid numerical gateway candidate")
    binding = digest({
        "profile": vars(profile), "session_mode": gateway.config.mode,
        "session_limits": vars(gateway.config.limits), "paid_authorized": gateway.paid_usage_authorized,
    })
    return Candidate(provider_id, model, execution, gateway.forecast, profile.forecast_revision,
                     profile.forecast_point_statistic, profile.forecast_quantiles, binding=binding)

def origins(series, window, horizon):
    """Enumerate causes before consulting target observations."""
    for end in range(window - 1, len(series), horizon):
        prefix = series[end - window + 1:end + 1]
        if all(b.start - a.start == MINUTE for a, b in zip(prefix, prefix[1:])):
            yield prefix


def candidates_at(scenario, partition, window, horizon):
    series = synthetic_series(scenario, partition)
    digest = series_digest(series)
    targets = {row.start: row for row in series}
    return digest, targets, tuple(origins(series, window, horizon))


def digest(data):
    return checksum(encode(data).encode())


def initialize(db):
    ensure_prediction_journal(db)
    db.execute("""CREATE TABLE IF NOT EXISTS forecast_lab_runs (
        id TEXT PRIMARY KEY, summary TEXT NOT NULL, digest TEXT NOT NULL
    )""")


def metrics(rows):
    if not rows:
        return None
    errors = [actual - forecast["prediction"] for forecast, actual in rows]
    return {
        "mae": fmean(map(abs, errors)), "rmse": math.sqrt(fmean(x*x for x in errors)),
        "direction_accuracy": fmean(
            (actual > f["baseline"]) - (actual < f["baseline"])
            == (f["prediction"] > f["baseline"]) - (f["prediction"] < f["baseline"])
            for f, actual in rows
        ),
    }


def summarize(records, candidates):
    groups = {}
    for f, latency, outcome in records:
        groups.setdefault((f["provider"], f["model"]), []).append((f, latency, outcome))

    def key(f):
        return (f["scenario"], f["origin_utc"])

    resolved = [
        {key(f): (f, out["close"]) for f, _, out in groups.get((c.provider, c.model), ())
         if out and out["status"] == "resolved"} for c in candidates
    ]
    active = [set(rows) for c, rows in zip(candidates, resolved) if not c.unavailable]
    matched = sorted(set.intersection(*active)) if active else []
    comparison = []
    baseline = metrics([resolved[0][k] for k in matched])
    for c, available in zip(candidates, resolved):
        rows = groups.get((c.provider, c.model), [])
        selected = [available[k] for k in matched] if not c.unavailable else []
        result = metrics(selected)
        quantile_scores = {}
        coverage = None
        if c.quantiles and selected:
            for index, q in enumerate(c.quantiles):
                deviations = [actual - f["quantiles"][index][1][-1] for f, actual in selected]
                quantile_scores[str(q)] = fmean(max(q*e, (q-1)*e) for e in deviations)
            if len(c.quantiles) >= 2:
                coverage = fmean(
                    f["quantiles"][0][1][-1] <= actual <= f["quantiles"][-1][1][-1]
                    for f, actual in selected
                )
        failures = {}
        for f, _, _ in rows:
            if f["failure"]:
                failures[f["failure"]] = failures.get(f["failure"], 0) + 1
        sequence = sorted(rows, key=lambda row: (row[0]["scenario_order"], row[0]["origin_utc"]))
        latencies = [ms for f, ms, _ in sequence if not f["failure"]]
        comparison.append({
            **c.identity(), "eligible": len(rows), "resolved": len(available),
            "matched": len(selected), "unresolved": sum(o is None and not f["failure"] for f, _, o in rows),
            "late": sum(bool(o and o["status"] == "late") for _, _, o in rows),
            "failures": failures, "metrics": result,
            "mae_improvement": baseline["mae"] - result["mae"] if baseline and result else None,
            "quantile_loss": quantile_scores, "interval_coverage": coverage,
            "first_inference_ms": latencies[0] if latencies else None,
            "warm_inference_mean_ms": fmean(latencies[1:]) if len(latencies) > 1 else None,
            "model_load_ms": c.cold_start_ms,
            "peak_process_rss_bytes": max((f["resources"]["peak_process_rss_bytes"] for f, _, _ in rows
                                           if f["resources"]), default=None),
            "process_cpu_seconds": (sum(f["resources"]["process_cpu_seconds"] for f, _, _ in rows if f["resources"])
                                    if any(f["resources"] for f, _, _ in rows) else None),
            "api_attempts": sum(bool(f["api"].get("attempted")) for f, _, _ in rows),
            "reported_cost_nano_usd": (sum(f["api"]["reported_cost_nano_usd"] for f, _, _ in rows
                                           if f["api"].get("reported_cost_nano_usd") is not None)
                                       if any(f["api"].get("reported_cost_nano_usd") is not None
                                              for f, _, _ in rows) else None),
            "estimated_nano_usd": (sum(f["api"]["estimated_nano_usd"] for f, _, _ in rows
                                       if f["api"].get("estimated_nano_usd") is not None)
                                   if any(f["api"].get("estimated_nano_usd") is not None for f, _, _ in rows) else None),
        })
    contradictions = sum(
        (left[k][0]["prediction"] - left[k][0]["baseline"])
        * (right[k][0]["prediction"] - right[k][0]["baseline"]) < 0
        for left, right in combinations(resolved[2:], 2) for k in matched if k in left and k in right
    )
    return {"matched_origins": len(matched), "models": comparison, "contradictory_directions": contradictions}


def run_benchmark(db, candidates=(), *, partition="development", window=6, horizon=2,
                  scenarios=SCENARIOS, statistic="mean", matched_horizon=None):
    if (type(window) is not int or not 2 <= window <= 32 or type(horizon) is not int
            or not 1 <= horizon <= 16 or partition not in PARTITIONS or statistic not in ("mean", "median")):
        raise ValueError("invalid benchmark selection")
    scenarios = tuple(scenarios)
    selected = (*baseline_candidates(statistic), *candidates)
    if (not scenarios or len(set(scenarios)) != len(scenarios) or set(scenarios) - set(SCENARIOS)
            or len(selected) > 6 or len({(c.provider, c.model) for c in selected}) != len(selected)
            or any(c.point_statistic != statistic for c in selected)):
        raise ValueError("bounded, distinct candidates must use a common point statistic")
    if partition == "holdout" and any(c.mode in ("remote", "mock") for c in selected):
        raise ValueError("remote and mock transport forbidden on holdout")
    if matched_horizon is not None and (partition != "development" or type(matched_horizon) is not int
                                       or not horizon <= matched_horizon <= 16):
        raise ValueError("matched origins require a valid development horizon")
    inputs = {}
    for scenario in scenarios:
        dataset, targets, windows = candidates_at(scenario, partition, window, matched_horizon or horizon)
        if matched_horizon is not None:
            windows = tuple(prefix for prefix in windows if all(
                prefix[-1].start + MINUTE * step in targets for step in range(1, matched_horizon + 1)))
        inputs[scenario] = dataset, targets, windows
    manifest = {
        "schema": 1, "partition": partition, "window": window, "horizon_minutes": horizon,
        "point_statistic": statistic, "datasets": {s: inputs[s][0] for s in inputs},
        "scenarios": list(scenarios), "models": [c.identity() for c in selected],
    }
    if matched_horizon is not None:
        manifest["matched_horizon_minutes"] = matched_horizon
    run_id = digest(manifest)
    initialize(db)
    cached = read_benchmark(db, run_id)
    if cached is not None:
        return {**cached, "execution_mode": "cached"}
    pending = []
    for candidate in selected:
        if candidate.unavailable:
            continue
        for scenario_order, (scenario, (dataset, targets, windows)) in enumerate(inputs.items()):
            for prefix in windows:
                request = ForecastRequest(candidate.provider, candidate.model, scenario, partition, dataset,
                                          prefix, prefix[-1].available_at, horizon, candidate.quantiles,
                                          execution=candidate.mode, point_statistic=statistic)
                target_start = prefix[-1].start + MINUTE * horizon
                origin = request.origin
                provenance = {
                    **candidate.identity(), "schema": 4, "synthetic": True, "run_id": run_id,
                    "scenario": scenario, "scenario_order": scenario_order,
                    "partition": partition, "dataset_sha256": dataset,
                    "context_sha256": series_digest(prefix), "window": window, "horizon_minutes": horizon,
                    "origin_utc": origin.isoformat(), "target_start_utc": target_start.isoformat(),
                }
                key = digest(provenance)
                # Serialize the check, inference and seal across SQLite writers, including other processes.
                with db:
                    db.execute("BEGIN IMMEDIATE")
                    if read_sealed_prediction(db, key) is None:
                        forecast, latency = infer(candidate, request, provenance)
                        seal_prediction(db, key, run_id, forecast, latency)
                pending.append((key, request, targets, target_start))
    # Reconciliation occurs only after all forecasts have been sealed.
    for key, request, targets, target_start in pending:
        with db:
            db.execute("BEGIN IMMEDIATE")
            stored = read_sealed_prediction(db, key)
            forecast = json.loads(stored[0])
            if forecast["failure"]:
                continue
            deadline = target_start + MINUTE
            if datetime.fromisoformat(forecast["available_at"]) >= deadline:
                seal_outcome(db, key, stored, encode({"status": "late"}))
            elif all(request.window[-1].start + MINUTE * step in targets
                     for step in range(1, request.horizon + 1)):
                target = targets[target_start]
                seal_outcome(db, key, stored, encode({
                    "status": "resolved", "close": target.close, "available_at": target.available_at.isoformat(),
                }))
    records = list(verified_predictions(db, run_id))
    report = {"id": run_id, **manifest, "eligible_origins": sum(len(x[2]) for x in inputs.values()),
              **summarize(records, selected), "records_digest": digest(records)}
    text = encode(report)
    with db:
        db.execute("INSERT OR IGNORE INTO forecast_lab_runs VALUES (?, ?, ?)", (run_id, text, checksum(text.encode())))
    return read_benchmark(db, run_id)


def run_matched_horizons(db, *, horizons=(1, 2, 4), window=6, scenarios=SCENARIOS):
    """Compare statistical baselines on the same origins across synthetic development regimes."""
    horizons = tuple(horizons)
    if (not horizons or any(type(horizon) is not int or not 1 <= horizon <= 16 for horizon in horizons)
            or len(set(horizons)) != len(horizons)):
        raise ValueError("invalid matched horizons")
    scenarios = tuple(scenarios)
    return {
        horizon: run_benchmark(db, window=window, horizon=horizon, matched_horizon=max(horizons),
                               scenarios=scenarios)
        for horizon in sorted(horizons)
    }


def infer(candidate, request, provenance):
    start, cpu = perf_counter(), process_time()
    failure = None
    api = {}
    values = None
    try:
        values, api = candidate.predict(request)
        values = validate_values(request, values.points, values.quantiles, values.revision)
    except AttemptError as exc:
        failure = str(exc)
        api = exc.metadata or {}
    except (ValueError, RuntimeError, ImportError, OSError):
        failure = "prediction_failed"
    latency = (perf_counter() - start) * 1000
    resources = None
    if candidate.mode == "local":
        import resource
        import sys

        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        resources = {"peak_process_rss_bytes": rss if sys.platform == "darwin" else rss * 1024,
                     "process_cpu_seconds": process_time() - cpu}
    return {
        **provenance, "returned_model": api.get("returned_model", candidate.model if values else None),
        "returned_revision": values.revision if values else None,
        "execution_mode": api.get("execution_mode", candidate.mode),
        "available_at": (request.origin + timedelta(milliseconds=latency)).isoformat(),
        "prediction": values.points[-1] if values else None, "points": values.points if values else (),
        "quantiles": values.quantiles if values else (), "baseline": request.window[-1].close,
        "failure": failure, "resources": resources, "runtime": api.get("runtime"),
        "api": {"attempted": "transport" in api and api.get("execution_mode") != "cached",
                "estimated_nano_usd": api.get("estimated_nano_usd"),
                "reported_tokens": api.get("reported_tokens"),
                "reported_cost_nano_usd": api.get("reported_cost_nano_usd")},
    }, latency


def read_benchmark(db, run_id):
    row = db.execute("SELECT summary,digest FROM forecast_lab_runs WHERE id=?", (run_id,)).fetchone()
    if row is None:
        return None
    text, seal = row
    if checksum(text.encode()) != seal:
        raise ValueError("forecast benchmark summary integrity mismatch")
    report = json.loads(text)
    if report["id"] != run_id or report["records_digest"] != digest(list(verified_predictions(db, run_id))):
        raise ValueError("forecast benchmark population integrity mismatch")
    return report


def council_forecast_evidence(report):
    if report["partition"] != "development":
        raise ValueError("forecast council evidence requires development partition")
    candidates = [m for m in report["models"] if m["mode"] != "statistical"]
    return {
        "matched": report["matched_origins"], "contradictions": report["contradictory_directions"],
        "insufficient": sum(not m["matched"] for m in candidates),
        "under_baseline": sum(m["mae_improvement"] is not None and m["mae_improvement"] < 0 for m in candidates),
        "late": sum(m["late"] for m in candidates),
        "unavailable": sum(bool(m["unavailable"]) for m in candidates),
        "cost_unknown": sum(m["mode"] == "remote" and m["estimated_nano_usd"] is None for m in candidates),
        "peak_memory_mib": max((m["peak_process_rss_bytes"] // (1024**2) for m in candidates
                                if m["peak_process_rss_bytes"] is not None), default=None),
        "estimated_nano_usd": sum(m["estimated_nano_usd"] or 0 for m in candidates),
    }
