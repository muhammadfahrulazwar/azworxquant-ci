"""Pinned, point-in-time synthetic evidence shared by the research stages."""

from dataclasses import asdict, dataclass
from datetime import datetime
from hashlib import sha256
import json
from math import isfinite
from pathlib import Path
from statistics import fmean

from azworxquant.v6 import macro, strategy_lab as lab
from azworxquant.v6.forecast_data import MINUTE, Observation
from azworxquant.v6.forecast_lab import metrics, origins
from azworxquant.v6.prediction import FILES, MODEL, REVISION

DATASET = "strategy-lab-aligned-v2"
FIXTURE = Path(__file__).resolve().parents[2] / "fixtures" / "research_aligned_v2.json"
FINGERPRINT = "8f439babaf03f5d44bfee5936fd928e9e1a32036ec86176b73edccf99c19b9b9"
CHRONOS_SOURCE = "e92ce1f306e69c4a2f734057178dc33b7d11e218"
MODEL_RUNTIME = {"torch": "2.15.0+cpu", "transformers": "5.26.0", "safetensors": "0.8.0"}
MODEL_IDENTITY = {"model": MODEL, "revision": REVISION, "artifacts": FILES, "source_revision": CHRONOS_SOURCE}


@dataclass(frozen=True)
class Identity:
    session: str
    dataset_sha256: str
    configuration_sha256: str
    market_sha256: str
    cutoff: str
    schema: int = 2
    instrument: str = "XAU/USD.V6SIM"
    timeframe: str = "M1"
    partition: str = "development"


def aligned_recipe():
    raw = FIXTURE.read_bytes()
    if sha256(raw).hexdigest() != FINGERPRINT:
        raise ValueError("aligned fixture integrity failed")
    recipe = json.loads(raw)
    if recipe["market_recipe_sha256"] != lab.FIXTURE_SHA:
        raise ValueError("incompatible market fixture")
    return recipe


def envelope(identity, source, payload, *, observed_at, available_at, artifact_sha256=None):
    header = {"identity": asdict(identity), "source": source, "observed_at": observed_at,
              "available_at": available_at, "verified": True,
              "source_sha256": artifact_sha256 or lab.digest(payload), "payload_sha256": lab.digest(payload)}
    return {**header, "id": lab.digest(header), "payload": payload}


def verify(identity, record):
    header = {k: v for k, v in record.items() if k not in ("id", "payload")}
    if (header["identity"] != asdict(identity) or header["verified"] is not True
            or identity.partition != "development" or record["id"] != lab.digest(header)
            or lab.digest(record["payload"]) != header["payload_sha256"]
            or not macro.utc(header["observed_at"]) <= macro.utc(header["available_at"]) <= macro.utc(identity.cutoff)):
        raise ValueError("incompatible or future research evidence")
    payload = record["payload"]
    cutoff = macro.utc(header["available_at"])
    source = header["source"]
    if source == "macro":
        rows = [*payload["history"], *payload["observations"].values()]
        if (payload["partition"] != "development" or macro.utc(payload["as_of"]) != cutoff
                or any(row["partition"] != "development" or row["availability"] is None
                       or not macro.utc(row["published"]) <= macro.utc(row["acquired"])
                       == macro.utc(row["availability"]) <= cutoff for row in rows)):
            raise ValueError("incompatible or future macro release")
    if source == "forecast":
        if (payload["source_sha256"] != identity.market_sha256
                or any(not macro.utc(row["origin"]) < macro.utc(row["resolved_at"]) <= cutoff
                       for row in payload["outcomes"])):
            raise ValueError("incompatible or future forecast outcome")
    if source == "market":
        if (payload["source"]["sha256"] != identity.market_sha256 or payload["partition"] != "development"
                or any(not macro.utc(row["start"]) < macro.utc(row["available_at"]) <= cutoff
                       for row in payload["observations"])):
            raise ValueError("incompatible or future market observation")
    return payload


def macro_report(identity, cutoff=None):
    cutoff = cutoff or identity.cutoff
    if macro.utc(cutoff) > macro.utc(identity.cutoff):
        raise ValueError("macro cutoff exceeds research decision")
    recipe = aligned_recipe()
    rows = [macro.Release("fixture-aligned", source=FIXTURE.name, kind="synthetic",
                          publication_verified=row["status"] != "scheduled", **row) for row in recipe["macro"]]
    report = macro.snapshot(rows, cutoff)
    for row in report["history"]:
        if row["partition"] != "development" or macro.utc(row["acquired"]) > macro.utc(cutoff):
            raise ValueError("ineligible macro release")
    return envelope(identity, "macro", report, observed_at=cutoff, available_at=cutoff, artifact_sha256=FINGERPRINT)


def forecast_pairs(market):
    rows = tuple(Observation(datetime.fromisoformat(row["start"]), datetime.fromisoformat(row["available_at"]),
                             float(row["close"])) for row in market["observations"])
    cutoff = macro.utc(market["available_at"])
    lookup = {row.start: row for row in rows}
    for window in origins(rows, 6, 1):
        actual = lookup.get(window[-1].start + MINUTE)
        if actual and window[-1].available_at < actual.available_at <= cutoff:
            yield window, actual


def chronos_payload(market, predictor, clock):
    rows = []
    for window, actual in forecast_pairs(market):
        origin = window[-1].available_at
        start = clock()
        points, quantiles = predictor.quantile_forecast([r.close for r in window], 1, (0.1, 0.9))
        latency = clock() - start
        point, = points
        (low,), (high,) = quantiles
        rows.append({"origin": origin.isoformat(), "resolved_at": actual.available_at.isoformat(),
                     "context_sha256": lab.digest([asdict(r) for r in window]), "actual": actual.close,
                     "baseline": window[-1].close, "prediction": point, "low": low, "high": high,
                     "inference_seconds": latency})
    return {"schema": 2, "dataset": FINGERPRINT, "source_sha256": market["source"]["sha256"],
            "cutoff": market["available_at"], "partition": "development", "identity": MODEL_IDENTITY,
            "runtime": predictor.runtime, "rows": rows}


def verified_chronos_rows(path, market):
    from azworxquant.v6.terminal_jobs import safe_file

    path = safe_file(path.parent, path.name, limit=256 * 1024)
    stored = json.loads(path.read_bytes())
    payload = stored["payload"]
    expected = list(forecast_pairs(market))
    if (stored["sha256"] != lab.digest(payload) or payload["schema"] != 2
            or payload["dataset"] != FINGERPRINT or payload["source_sha256"] != market["source"]["sha256"]
            or payload["cutoff"] != market["available_at"] or payload["partition"] != "development"
            or payload["identity"] != MODEL_IDENTITY or payload["runtime"] != MODEL_RUNTIME or not expected or len(payload["rows"]) != len(expected)):
        raise ValueError("Chronos artifact identity mismatch")
    rows = payload["rows"]
    for row, (window, actual) in zip(rows, expected):
        numbers = [row[key] for key in ("low", "high", "prediction", "inference_seconds")]
        if (row["origin"] != window[-1].available_at.isoformat()
                or row["resolved_at"] != actual.available_at.isoformat()
                or row["context_sha256"] != lab.digest([asdict(r) for r in window])
                or row["actual"] != actual.close or row["baseline"] != window[-1].close
                or any(type(x) not in (int, float) or not isfinite(x) for x in numbers)
                or not row["low"] <= row["prediction"] <= row["high"] or row["inference_seconds"] < 0
                or row["inference_seconds"] >= (actual.available_at - window[-1].available_at).total_seconds()):
            raise ValueError("incompatible or future Chronos outcome")

    return stored


def chronos_report(path, market):
    if path is None:
        return {"available": False, "reason": "verified_chronos_artifact_unavailable"}
    stored = verified_chronos_rows(path, market)
    payload = stored["payload"]
    rows = payload["rows"]
    scores = metrics([(row, row["actual"]) for row in rows])
    scores["interval_coverage"] = fmean(row["low"] <= row["actual"] <= row["high"] for row in rows)
    scores["mean_interval_width"] = fmean(row["high"] - row["low"] for row in rows)
    return {"available": True, "artifact_sha256": stored["sha256"], "identity": MODEL_IDENTITY,
            "scores": scores, "runtime": payload["runtime"], "resolved": len(rows),
            "inference_seconds": sum(row["inference_seconds"] for row in rows)}
