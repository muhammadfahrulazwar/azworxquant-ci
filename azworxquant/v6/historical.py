"""Run authorized local sessions through RC10 with a sealed chronological split."""
import argparse
from collections import Counter
from contextlib import closing
from dataclasses import asdict, replace
from datetime import timedelta
from decimal import Decimal, ROUND_CEILING
import json
from pathlib import Path
import sqlite3
import sys

from azworxquant.contracts import parse_utc
from azworxquant.market_data.core import checksum
from azworxquant.v6.admission import historical_admission, require_research_source
from azworxquant.v6.assumptions import Assumptions
from azworxquant.v6.backtest import _run
from azworxquant.v6.candles import TIMEFRAMES
from azworxquant.v6.ledger import Ledger, encode
from azworxquant.v6.rc10 import PIN, require_environment
from azworxquant.v6.structure import MarketStructure
from azworxquant.v6.tick_import import REPO, read_verified

STRATEGIES = ("S0", "S1", "S2")
MAX_TICKS = 250_000


def code_identity():
    return checksum(b"".join(path.read_bytes() for path in sorted(Path(__file__).parent.glob("*.py"))))


def metrics(result, equity, quantity):
    fills = result["fills"]
    pnl = [
        (Decimal(sell["price"]) - Decimal(buy["price"])) * quantity
        - Decimal(buy["fee"]) - Decimal(sell["fee"])
        for buy, sell in zip(fills[::2], fills[1::2])
    ]
    losses = -sum(p for p in pnl if p < 0)
    return {
        "net_pnl_usd": result["net_pnl_usd"],
        "commission_usd": str(sum(Decimal(fill["fee"]) for fill in fills)),
        "modeled_slippage_usd": str(len(fills) * Decimal(result["model"]["slippage_usd"]) * quantity),
        "drawdown_usd": result["max_drawdown_usd"],
        "closed_trades": len(pnl),
        "open_position": not result["flat"],
        "exposed_quote_fraction": sum(row["exposed"] for row in equity) / len(equity),
        "rejections": dict(Counter(order["denial"] for order in result["orders"]
                                   if order["status"] == "denied")),
        "win_rate": sum(value > 0 for value in pnl) / len(pnl) if pnl else None,
        "profit_factor": str(sum(p for p in pnl if p > 0) / losses) if losses else None,
    }


def compare(database: Path, directory: Path, split: str, *, native_evidence=None, **options):
    if native_evidence is None:
        return _compare(database, directory, split, **options)
    with historical_admission(native_evidence):
        return _compare(database, directory, split, **options)


def _compare(database: Path, directory: Path, split: str, *, holdout=False,
             settings=None, max_gap_seconds=60):
    require_environment()
    if database.resolve().is_relative_to(REPO):
        raise ValueError("keep historical research database outside the repository")
    manifest, ticks = read_verified(directory)
    require_research_source(manifest["data_kind"])
    boundary = parse_utc(split)
    if (not 1 <= max_gap_seconds <= 60 or len(ticks) > MAX_TICKS
            or not ticks[0].event_utc < boundary <= ticks[-1].event_utc
            or boundary.second or boundary.microsecond):
        raise ValueError("expected bounded session and interior minute-aligned split")
    if any(b.event_utc - a.event_utc > timedelta(seconds=max_gap_seconds)
           for a, b in zip(ticks, ticks[1:])):
        raise ValueError("source gap exceeds the declared limit")
    supplied = settings or {}
    if "price_precision" in supplied:
        raise ValueError("price precision comes from the verified dataset")
    config = Assumptions(price_precision=manifest["price_precision"], **supplied)
    plan = {"dataset_manifest": checksum(encode(manifest).encode()), "split": split,
            "max_gap_seconds": max_gap_seconds, "engine": PIN, "code_sha256": code_identity(),
            "configuration": asdict(config), "strategy_set": STRATEGIES}
    selected = tuple(tick for tick in ticks if (tick.event_utc >= boundary) == holdout)
    # The holdout evaluates the predeclared baseline only, with fresh strategy state.
    variants = {"baseline": (config, selected)}
    if not holdout:
        wider = tuple(replace(tick, ask=tick.bid + ((tick.spread * 2 / config.price_tick)
                              .to_integral_value(rounding=ROUND_CEILING)) * config.price_tick)
                      for tick in selected)
        variants.update(
            spread_x2=(config, wider),
            slippage_alternate=(replace(config, slippage_ticks=1 - config.slippage_ticks), selected),
            latency_plus_100ms=(replace(config, latency_ms=min(60_000, config.latency_ms + 100)), selected),
        )
    with closing(sqlite3.connect(database)) as db:
        with db:
            db.execute("CREATE TABLE IF NOT EXISTS research_plan (dataset TEXT PRIMARY KEY, plan TEXT NOT NULL)")
            if not holdout:
                db.execute("INSERT OR IGNORE INTO research_plan VALUES (?, ?)",
                           (manifest["sha256"], encode(plan)))
            stored = db.execute("SELECT plan FROM research_plan WHERE dataset = ?",
                                (manifest["sha256"],)).fetchone()
            if stored != (encode(plan),):
                raise ValueError("holdout or research plan differs from the sealed plan")
        results = []
        for name, (scenario, data) in variants.items():
            for strategy in STRATEGIES:
                run_manifest = {**plan, "schema": 2, "dataset": manifest, "strategy": strategy,
                                "partition": "holdout" if holdout else "development",
                                "scenario": name, "configuration": asdict(scenario)}
                results.append(_simulate(db, data, scenario, run_manifest))
        return results


def _simulate(db, data, config, manifest):
    structures = {tf: MarketStructure(tf, order_blocks=True) for tf in TIMEFRAMES}
    bars, events, equity = [], [], {}

    def observe(bar):
        if bar.minutes == 1:
            bars.append(asdict(bar))
        events.extend(asdict(event) for event in structures[bar.minutes].add(bar))

    def mark(tick, value, drawdown, exposed):
        equity[tick.sequence] = {"utc": tick.event_utc.isoformat(), "equity": str(value),
                                 "drawdown": str(drawdown), "exposed": exposed}

    ledger = Ledger(db, manifest, fee=config.fee, quantity=config.quantity)
    result = _run(manifest["strategy"], False, None, observe, rc10=True, dataset=data,
                  assumptions=config, on_fill=ledger.record, on_equity=mark)
    path = list(equity.values())
    summary = metrics(result, path, config.quantity)
    ledger.complete(result, events, bars, extra={"equity": path, "metrics": summary})
    return {"id": ledger.run_id, "strategy": manifest["strategy"], "scenario": manifest["scenario"],
            "partition": manifest["partition"], "metrics": summary}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset", type=Path)
    parser.add_argument("database", type=Path)
    parser.add_argument("--split", required=True)
    parser.add_argument("--holdout", action="store_true")
    parser.add_argument("--config", type=Path, help="JSON assumptions; decimal values must be strings")
    parser.add_argument("--max-gap-seconds", type=int, default=60)
    parser.add_argument("--native-evidence", type=Path, help="hash-pinned RC10 admission evidence (required for historical data)")
    args = parser.parse_args()
    config = json.loads(args.config.read_text()) if args.config else {}
    config = {key: value if key in {"slippage_ticks", "latency_ms", "price_precision", "settlement"}
              else Decimal(value) for key, value in config.items()}

    def offline(event, _args):
        if event in {"socket.connect", "socket.getaddrinfo"}:
            raise RuntimeError("network forbidden during historical research")

    sys.addaudithook(offline)
    print(json.dumps(compare(args.database, args.dataset, args.split, holdout=args.holdout,
                             settings=config, max_gap_seconds=args.max_gap_seconds,
                             native_evidence=args.native_evidence), indent=2))


if __name__ == "__main__":
    main()
