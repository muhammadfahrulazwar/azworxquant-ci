"""Bounded, restart-safe prospective polling of the existing official CPI endpoint."""

from contextlib import closing
from datetime import datetime, timedelta, timezone
import re
import sqlite3

from azworxquant.v6 import macro_bls
from azworxquant.v6.ledger import encode
from azworxquant.v6.macro import utc

ATTEMPT_LIMIT = 8
MIN_INTERVAL = timedelta(minutes=1)
WINDOW = timedelta(minutes=30)


def poll(path, period, *, clock=lambda: datetime.now(timezone.utc), exchange=macro_bls.fetch):
    if not isinstance(period, str) or not re.fullmatch(r"20\d\d-(0[1-9]|1[0-2])-01", period):
        raise ValueError("expected reference month YYYY-MM-01")
    started = utc(clock())
    view = macro_bls.public_snapshot(path, started)
    scheduled = next((row for row in view["schedule"] if row["period"] == period), None)
    if not scheduled:
        return {"status": "official_schedule_unavailable", "requests": 0}
    release = utc(scheduled["scheduled"])
    before = macro_bls.public_snapshot(path, release - timedelta(microseconds=1))
    baseline = before["latest"]
    if not baseline or utc(scheduled["acquired"]) >= release:
        return {"status": "pre_release_baseline_or_schedule_unavailable", "requests": 0}
    if any(row["period"] == period and row["actual"] is not None for row in before["history"]):
        return {"status": "observation_predates_schedule", "requests": 0}
    if started < release:
        return {"status": "before_release", "scheduled": scheduled["scheduled"], "requests": 0}
    prior = next((row for row in view["history"] if row["period"] == period and row["actual"] is not None
                  and release <= utc(row["acquired"]) <= release + WINDOW), None)
    if prior:
        return outcome(prior, scheduled, baseline, requests=0)
    if started >= release + WINDOW:
        return {"status": "capture_window_closed", "requests": 0}
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("BEGIN IMMEDIATE")
        db.execute("""CREATE TABLE IF NOT EXISTS cpi_attempt_v1 (
            period TEXT, scheduled TEXT, started TEXT, status TEXT, evidence TEXT,
            PRIMARY KEY (period, started))""")
        attempts = db.execute("SELECT started,status FROM cpi_attempt_v1 WHERE period=? ORDER BY started",
                              (period,)).fetchall()
        if any(status == "rate_limited" for _, status in attempts):
            return {"status": "rate_limit_stop", "requests": 0}
        if len(attempts) >= ATTEMPT_LIMIT:
            return {"status": "request_budget_exhausted", "requests": 0}
        if attempts and started < utc(attempts[-1][0]) + MIN_INTERVAL:
            return {"status": "cooldown", "requests": 0}
        db.execute("INSERT INTO cpi_attempt_v1 VALUES (?,?,?,?,?)",
                   (period, scheduled["scheduled"], started.isoformat(), "pending",
                    encode({"schedule": scheduled, "baseline": baseline})))
    try:
        raw = exchange(macro_bls.BLS_ENDPOINT)
        acquired = utc(clock())
        rows = macro_bls.observations(raw, acquired)
        if not started <= acquired <= release + WINDOW:
            raise ValueError("response outside capture window")
        macro_bls.save_capture(path, macro_bls.BLS_ENDPOINT, acquired, raw)
        found = next((row for row, _ in rows if row.period == period and row.actual is not None), None)
        result = (outcome({**found.payload(), "source_sha256": macro_bls.checksum(raw)}, scheduled, baseline, requests=1)
                  if found else {"status": "target_value_unavailable", "requests": 1})
    except (ValueError, OSError, TypeError, KeyError) as exc:
        result = {"status": str(exc) if isinstance(exc, macro_bls.AcquisitionError) else "invalid_or_unavailable_response",
                  "requests": 1}
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("UPDATE cpi_attempt_v1 SET status=? WHERE period=? AND started=?",
                   (result["status"], period, started.isoformat()))
    return result


def outcome(row, schedule, baseline, *, requests):
    return {"status": "first_observed", "requests": requests, "period": row["period"], "value": row["actual"],
            "source_sha256": row["source_sha256"], "first_observed_at": row["acquired"],
            "scheduled": schedule["scheduled"], "schedule_sha256": schedule["source_sha256"],
            "baseline": {"period": baseline["period"], "value": baseline["actual"],
                         "acquired": baseline["acquired"], "sha256": baseline["source_sha256"]},
            "exact_release_vintage_verified": False, "historical_eligible": False}
