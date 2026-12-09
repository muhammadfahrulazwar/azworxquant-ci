"""Comparable strategy and forecast projections over verified synthetic artifacts."""

from collections import Counter
from decimal import Decimal
from statistics import fmean
from time import perf_counter

from azworxquant.v6 import research_evidence as aligned, strategy_lab as lab
from azworxquant.v6.forecast_data import ForecastRequest
from azworxquant.v6.forecast_lab import baseline_candidates, metrics

EXTRA_SLIPPAGE = Decimal("0.05")


def strategy_comparison(batch):
    evidence = batch["evidence"]
    manifest = evidence["manifest"]
    if (evidence["holdout_runs"] != 0 or not manifest["synthetic"]
            or manifest["dataset"]["recipe_sha256"] != lab.FIXTURE_SHA):
        raise ValueError("unsupported benchmark evidence scope")
    folds = evidence["folds"]
    frozen = Counter()
    for fold in folds:
        if (fold["training_end"] >= fold["validation_start"]
                or fold["selection_sha256"] != lab.digest({k: v for k, v in fold.items() if k != "selection_sha256"})):
            raise ValueError("benchmark folds overlap")
        parameter = fold["frozen_parameters"]
        frozen[parameter["lookback"], parameter["dip_cents"]] += 1
    by_identity = {}
    for row in evidence["rows"]:
        spec = row["spec"]
        if spec["partition"] != "validation":
            continue
        key = (spec["scenario"], spec["strategy"], spec["fold"])
        if key in by_identity:
            raise ValueError("duplicate validation observation")
        by_identity[key] = row
    comparisons = []
    for scenario in lab.SCENARIOS:
        for strategy in (*lab.BASELINES, "S3"):
            rows = [by_identity[scenario, strategy, fold["fold"]] for fold in folds]
            for row, fold in zip(rows, folds):
                if (row["spec"]["session"] != fold["validation_session"]
                        or (strategy == "S3" and row["spec"]["parameters"] != fold["frozen_parameters"])
                        or row["outcome"]["assumptions"]["scenario"] != scenario
                        or row["outcome"]["assumptions"] != by_identity[scenario, "S0", fold["fold"]]["outcome"]["assumptions"]):
                    raise ValueError("unmatched validation session or execution assumptions")
            scores = [r["outcome"]["metrics"] for r in rows]
            total_quotes = sum(m["quote_count"] for m in scores)
            net = sum(Decimal(m["net_pnl_usd"]) for m in scores)
            affected = sum(len(r["outcome"]["fills"]) + int(r["outcome"]["metrics"]["open_position"]) for r in rows)
            comparisons.append({
                "strategy": strategy, "scenario": scenario, "runs": [r["id"] for r in rows],
                "net_pnl_usd": str(net),
                "drawdown_usd": str(max(Decimal(m["drawdown_usd"]) for m in scores)),
                "closed_trades": sum(m["closed_trades"] for m in scores),
                "entries": sum(m["entries"] for m in scores), "inactive_folds": sum(not m["entries"] for m in scores),
                "turnover_usd": str(sum(Decimal(m["turnover_usd"]) for m in scores)),
                "quote_exposure_fraction": str(sum(Decimal(m["quote_exposure_fraction"]) * m["quote_count"]
                                                   for m in scores) / total_quotes),
                "extra_slippage_fixed_fills_usd": str(net - EXTRA_SLIPPAGE * affected),
            })
    baselines = {r["strategy"]: Decimal(r["net_pnl_usd"]) for r in comparisons if r["scenario"] == "base"}
    for item in comparisons:
        item["delta_vs_base_usd"] = str(Decimal(item["net_pnl_usd"]) - baselines[item["strategy"]])
    ranks = {}
    for field, reverse in (("net_pnl_usd", True), ("drawdown_usd", False), ("closed_trades", True)):
        base = sorted((item for item in comparisons if item["scenario"] == "base"),
                      key=lambda r: Decimal(r[field]), reverse=reverse)
        values = list(dict.fromkeys(Decimal(row[field]) for row in base))
        ranks[field] = [{"rank": values.index(Decimal(row[field])) + 1, **row} for row in base]
    return {"schema": 1, "scope": "synthetic exploratory walk-forward", "batch": batch["id"],
            "comparison": comparisons, "rankings": ranks,
            "fixed_fill_slippage_per_side_usd": str(EXTRA_SLIPPAGE),
            "stability": [{"lookback": lookback, "dip_cents": dip, "frozen_folds": count}
                          for (lookback, dip), count in sorted(frozen.items())],
            "frozen_parameter_changes": sum(a["frozen_parameters"] != b["frozen_parameters"]
                                           for a, b in zip(folds, folds[1:]))}


def aligned_forecast_comparison(market, chronos_path):
    pairs = list(aligned.forecast_pairs(market))
    outputs = []
    for candidate in baseline_candidates("mean"):
        rows = []
        for window, actual in pairs:
            request = ForecastRequest(candidate.provider, candidate.model, "sideways", "development",
                                      market["source"]["sha256"], window, window[-1].available_at, 1,
                                      execution="statistical")
            start = perf_counter()
            values, _ = candidate.predict(request)
            elapsed = perf_counter() - start
            rows.append({"origin": request.origin.isoformat(), "resolved_at": actual.available_at.isoformat(),
                         "actual": actual.close, "prediction": values.points[0], "baseline": window[-1].close,
                         "inference_seconds": elapsed})
        outputs.append(forecast_summary(candidate.model, rows, len(pairs)))
    if chronos_path:
        stored = aligned.verified_chronos_rows(chronos_path, market)
        payload = stored["payload"]
        rows = payload["rows"]
        model = forecast_summary(aligned.MODEL, rows, len(pairs))
        model.update(archive_sha256=stored["sha256"], revision=aligned.REVISION,
                     peak_rss_bytes=payload.get("peak_rss_bytes"), cold_start_seconds=payload.get("cold_start_seconds"),
                     interval_coverage=fmean(row["low"] <= row["actual"] <= row["high"] for row in rows),
                     mean_interval_width=fmean(row["high"] - row["low"] for row in rows),
                     nominal_interval_coverage=0.8)
        outputs.append(model)
    else:
        outputs.append({"model": aligned.MODEL, "status": "unavailable", "rows": []})
    return {"schema": 1, "scope": "synthetic aligned development", "matched_origins": len(pairs),
            "horizon_minutes": 1, "context_bars": 6, "source_sha256": market["source"]["sha256"],
            "models": outputs}


def forecast_summary(model, rows, eligible):
    return {"model": model, "status": "available", "scores": metrics([(row, row["actual"]) for row in rows]),
            "coverage": len(rows) / eligible if eligible else None,
            "mean_latency_ms": fmean(row["inference_seconds"] for row in rows) * 1000,
            "rows": rows}
