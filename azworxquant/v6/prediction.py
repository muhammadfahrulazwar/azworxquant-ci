"""Offline univariate prediction research, separate from orders and risk."""
import argparse
from contextlib import closing
from datetime import datetime, timedelta
from hashlib import file_digest
from importlib.metadata import version
import json
import math
import os
from pathlib import Path
import sqlite3
import sys
from typing import Protocol
from time import perf_counter

from azworxquant.market_data.core import checksum
from azworxquant.v6.ledger import encode, read_completed
from azworxquant.v6.tick_import import REPO

MODEL = "amazon/chronos-bolt-tiny"
REVISION = "a0e552de83495b5c28c14c71c374f3e33280b340"
FILES = {
    "config.json": "278f0086733031635fb1c861cb01c1bad6477420c7fcb19381a2993e335785e0",
    "model.safetensors": "75068728d376d2bec670379eeef4bfb4d24c0cfe24d957451f8d19b447030a32",
}


def chronos(directory: Path):
    for name, digest in FILES.items():
        artifact = directory / name
        if not artifact.is_file():
            raise ValueError(f"unverified model artifact: {name}")
        with artifact.open("rb") as handle:
            if file_digest(handle, "sha256").hexdigest() != digest:
                raise ValueError(f"unverified model artifact: {name}")
    os.environ.update(HF_HUB_OFFLINE="1", TRANSFORMERS_OFFLINE="1")
    import torch
    from chronos import BaseChronosPipeline

    torch.set_num_threads(2)
    pipeline = BaseChronosPipeline.from_pretrained(
        str(directory.resolve()), device_map="cpu", local_files_only=True, use_safetensors=True,
    )

    def quantile_forecast(context, horizon, levels):
        with torch.inference_mode():
            quantiles, median = pipeline.predict_quantiles(
                torch.tensor(context, dtype=torch.float32), prediction_length=horizon, quantile_levels=list(levels),
            )
        # Chronos-Bolt's second output is p50 despite its upstream variable name.
        return median[0].tolist(), quantiles[0].transpose(0, 1).tolist()

    def predict(context, horizon):
        points, _ = quantile_forecast(context, horizon, (0.5,))
        return points

    predict.quantile_forecast = quantile_forecast
    predict.identity = {"model": MODEL, "revision": REVISION, "artifacts": FILES}
    predict.runtime = {name: version(name) for name in ("torch", "transformers", "safetensors")}
    return predict


class NumericalForecaster(Protocol):
    """A causal univariate forecast callable for the sealed prediction journal."""

    def __call__(self, context: list[float], horizon: int) -> list[float]: ...



def ensure_prediction_journal(db):
    db.execute("""CREATE TABLE IF NOT EXISTS predictions (
        id TEXT PRIMARY KEY, run_id TEXT NOT NULL, forecast TEXT NOT NULL,
        latency_ms REAL NOT NULL, outcome TEXT
    )""")
    db.execute("""CREATE TABLE IF NOT EXISTS prediction_integrity (
        id TEXT PRIMARY KEY, digest TEXT NOT NULL
    )""")


def seal_prediction(db, key, run_id, forecast, latency):
    text = json.dumps(forecast, sort_keys=True, allow_nan=False)
    cursor = db.execute("INSERT OR IGNORE INTO predictions VALUES (?, ?, ?, ?, NULL)",
                        (key, run_id, text, latency))
    if cursor.rowcount:
        db.execute("INSERT INTO prediction_integrity VALUES (?, ?)",
                   (key, checksum(encode([text, latency, None]).encode())))


def read_sealed_prediction(db, key):
    row = db.execute("""SELECT p.forecast,p.latency_ms,p.outcome,i.digest FROM predictions p
        LEFT JOIN prediction_integrity i ON i.id=p.id WHERE p.id=?""", (key,)).fetchone()
    if row is not None:
        if row[3] != checksum(encode(list(row[:3])).encode()):
            raise ValueError("forecast integrity mismatch")
        return row[:3]
    return None


def seal_outcome(db, key, stored, outcome):
    if stored[2] is not None and stored[2] != outcome:
        raise ValueError("prediction outcome changed")
    cursor = db.execute("UPDATE predictions SET outcome=? WHERE id=? AND outcome IS ?",
                        (outcome, key, stored[2]))
    if cursor.rowcount != 1:
        raise ValueError("prediction outcome reconciliation failed")
    db.execute("UPDATE prediction_integrity SET digest=? WHERE id=?",
               (checksum(encode([stored[0], stored[1], outcome]).encode()), key))

def evaluate(bars, db, run_id, predictor: NumericalForecaster | None, *, window=8, horizon=1, synthetic=True):
    """Forecast from a rolling prefix and only then reconcile available future bars."""
    if not 2 <= window <= 512 or not 1 <= horizon <= 16:
        raise ValueError("unsupported window or horizon")
    starts = [datetime.fromisoformat(row["start"]) for row in bars]
    availability = [datetime.fromisoformat(row["available_at"]) for row in bars]
    if (any(b <= a for a, b in zip(starts, starts[1:]))
            or any(b < a for a, b in zip(availability, availability[1:]))
            or any(available < start + timedelta(minutes=1)
                   for start, available in zip(starts, availability))):
        raise ValueError("prediction requires chronologically available closed M1 bars")
    ensure_prediction_journal(db)
    identity = getattr(predictor, "identity", {"model": "custom-unverified" if predictor else "last-close",
                                                "revision": None})
    if predictor and identity["model"] == MODEL and identity != {"model": MODEL, "revision": REVISION, "artifacts": FILES}:
        raise ValueError("invalid Chronos identity")
    count = 0
    for end in range(window - 1, len(bars), horizon):
        prefix = bars[end - window + 1:end + 1]
        times = starts[end - window + 1:end + 1]
        if any(b - a != timedelta(minutes=1) for a, b in zip(times, times[1:])):
            continue
        context = [float(row["close"]) for row in prefix]
        origin = availability[end]
        target_start = times[-1] + timedelta(minutes=horizon)
        # Forecast must be available before the final target candle closes.
        if origin >= target_start + timedelta(minutes=1):
            continue
        provenance = {"run_id": run_id, **identity, "schema": 3,
                      "runtime": getattr(predictor, "runtime", {}), "window": window,
                      "window_start_utc": times[0].isoformat(), "context_sha256": checksum(encode(prefix).encode()),
                      "origin_utc": origin.isoformat(), "target_start_utc": target_start.isoformat(),
                      "horizon_minutes": horizon, "synthetic": synthetic}
        key = checksum(encode(provenance).encode())
        stored = db.execute("SELECT forecast, latency_ms, outcome FROM predictions WHERE id = ?", (key,)).fetchone()
        if stored is None:
            start = perf_counter()
            values = predictor(context, horizon) if predictor else [context[-1]] * horizon
            elapsed = (perf_counter() - start) * 1000
            if len(values) != horizon:
                raise ValueError("model returned the wrong forecast horizon")
            if any(type(value) not in (int, float) or not math.isfinite(value) for value in values):
                raise ValueError("model returned a non-finite or non-numeric forecast")
            forecast = {**provenance, "prediction": values[-1], "baseline": context[-1]}
            forecast["available_at"] = (origin + timedelta(milliseconds=elapsed)).isoformat()
            with db:
                seal_prediction(db, key, run_id, forecast, elapsed)
        stored = read_sealed_prediction(db, key)
        forecast = json.loads(stored[0])
        available = datetime.fromisoformat(forecast["available_at"])
        target_index = end + horizon
        if target_index < len(bars) and available < target_start + timedelta(minutes=1):
            target = bars[target_index]
            if (all(starts[end + i] == times[-1] + timedelta(minutes=i) for i in range(1, horizon + 1))
                    and datetime.fromisoformat(target["start"]) == target_start
                    and datetime.fromisoformat(target["available_at"]) > origin):
                actual = float(target["close"])
                outcome = encode({"close": actual, "available_at": target["available_at"],
                                  "absolute_error": abs(actual - forecast["prediction"]),
                                  "baseline_error": abs(actual - forecast["baseline"])})
                with db:
                    seal_outcome(db, key, stored, outcome)
        count += 1
    return count


def verified_predictions(db, run_id):
    rows = db.execute("""SELECT p.forecast,p.latency_ms,p.outcome,i.digest FROM predictions p
        LEFT JOIN prediction_integrity i ON i.id=p.id WHERE p.run_id=? ORDER BY p.id""", (run_id,)).fetchall()
    for forecast, latency, outcome, digest in rows:
        if digest != checksum(encode([forecast, latency, outcome]).encode()):
            raise ValueError("prediction evidence integrity mismatch")
        yield json.loads(forecast), latency, json.loads(outcome) if outcome else None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ledger", type=Path)
    parser.add_argument("run_id")
    parser.add_argument("journal", type=Path)
    parser.add_argument("--model", type=Path)
    parser.add_argument("--window", type=int, default=8)
    parser.add_argument("--horizon", type=int, default=1)
    args = parser.parse_args()
    if args.ledger.resolve() == args.journal.resolve() or args.journal.resolve().is_relative_to(REPO):
        parser.error("store predictions in a separate SQLite file outside the repository")

    def offline(event, _args):
        if event in {"socket.connect", "socket.getaddrinfo"}:
            raise RuntimeError("network forbidden during prediction")

    sys.addaudithook(offline)
    with closing(sqlite3.connect(args.ledger.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        _, evidence = read_completed(db, args.run_id)
    predictor = chronos(args.model) if args.model else None
    with closing(sqlite3.connect(args.journal)) as db:
        print(evaluate(evidence["bars"], db, args.run_id, predictor, window=args.window,
                       horizon=args.horizon, synthetic=evidence["replay"]["synthetic"]))


if __name__ == "__main__":
    main()
