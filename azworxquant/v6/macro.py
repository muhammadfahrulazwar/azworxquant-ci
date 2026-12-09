"""Offline macroeconomic releases, revision ledger and point-in-time research."""
from calendar import monthrange
from contextlib import closing
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, localcontext
from pathlib import Path
import json
import re
import sqlite3
from types import MappingProxyType
from typing import Literal

from azworxquant.market_data.core import checksum
from azworxquant.v6.ledger import encode

UTC = timezone.utc
SCHEMA = 1
FIXTURE = Path(__file__).resolve().parents[2] / "fixtures" / "macro_development_v1.json"
FIXTURE_SHA256 = "f4f58a0cc37e120fc54bf1c2db20d9e07e80b2d9e82f90f961741a8c4ba94d64"
DEMO_AS_OF = datetime(2025, 5, 16, 14, tzinfo=UTC)


def utc(value: datetime | str) -> datetime:
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError("explicit timestamp offset required")
    return value.astimezone(UTC)


def number(value: str) -> Decimal:
    if not isinstance(value, str) or not re.fullmatch(r"-?[0-9]{1,16}(?:\.[0-9]{1,12})?", value):
        raise ValueError("invalid macro decimal")
    return Decimal(value)


@dataclass(frozen=True)
class Indicator:
    id: str
    title: str
    category: str
    frequency: Literal["daily", "weekly", "monthly", "quarterly"]
    unit: str
    adjustment: str
    institution: str
    stale_days: int
    publication: str
    revisions: str
    country: str = "US"
    upstream: str = "FRED"
    access: str = "Candidate only. Rights and retention require series-level approval."
    timestamps: str = "Source date identifies the reference period. Availability requires separate evidence."
    missing: str = "Null or FRED dot. Never interpolate or forward-fill."

    @property
    def source(self):
        return f"https://fred.stlouisfed.org/series/{self.id}"


def registry(entries):
    result = {}
    for entry in entries:
        if (not re.fullmatch(r"[A-Z0-9_]+", entry.id) or entry.id in result
                or entry.frequency not in {"daily", "weekly", "monthly", "quarterly"}
                or entry.stale_days <= 0 or not entry.title or not entry.publication
                or not entry.revisions or not entry.unit or not entry.adjustment):
            raise ValueError("invalid macro registry")
        result[entry.id] = entry
    return MappingProxyType(result)


INDICATORS = registry([
    Indicator("CPIAUCSL", "Consumer price index", "Inflation", "monthly", "index 1982–84=100",
              "SA", "BLS", 45, "BLS CPI calendar, typically 08:30 ET", "Seasonal factors revised"),
    Indicator("CPILFESL", "Core consumer price index", "Inflation", "monthly", "index 1982–84=100",
              "SA", "BLS", 45, "BLS CPI calendar, typically 08:30 ET", "Seasonal factors revised"),
    Indicator("PCEPI", "PCE price index", "Inflation", "monthly", "index 2017=100",
              "SA", "BEA", 45, "BEA Personal Income and Outlays calendar", "Monthly and comprehensive revisions"),
    Indicator("PCEPILFE", "Core PCE price index", "Inflation", "monthly", "index 2017=100",
              "SA", "BEA", 45, "BEA Personal Income and Outlays calendar", "Monthly and comprehensive revisions"),
    Indicator("PPIACO", "Producer prices, all commodities", "Inflation", "monthly", "index 1982=100",
              "NSA", "BLS", 45, "BLS PPI calendar", "Preliminary observations can be revised"),
    Indicator("DFEDTARL", "Fed target lower bound", "Monetary policy", "daily", "%",
              "NSA", "Federal Reserve", 7, "FOMC statement and implementation note", "Corrections possible"),
    Indicator("DFEDTARU", "Fed target upper bound", "Monetary policy", "daily", "%",
              "NSA", "Federal Reserve", 7, "FOMC statement and implementation note", "Corrections possible"),
    Indicator("EFFR", "Effective federal funds rate", "Monetary policy", "daily", "%",
              "NSA", "New York Fed", 7, "Next business day, typically 09:00 ET", "Corrections possible"),
    Indicator("DGS2", "Nominal Treasury yield, 2Y", "Yields", "daily", "%",
              "NSA", "Federal Reserve", 7, "H.15 publication", "Corrections possible"),
    Indicator("DGS10", "Nominal Treasury yield, 10Y", "Yields", "daily", "%",
              "NSA", "Federal Reserve", 7, "H.15 publication", "Corrections possible"),
    Indicator("DFII10", "Real Treasury yield, 10Y", "Yields", "daily", "%",
              "NSA", "Federal Reserve", 7, "H.15 publication", "Corrections possible"),
    Indicator("PAYEMS", "Nonfarm payrolls", "Employment", "monthly", "thousands of persons",
              "SA", "BLS", 45, "BLS Employment Situation calendar", "Monthly and benchmark revisions"),
    Indicator("UNRATE", "Unemployment rate", "Employment", "monthly", "%",
              "SA", "BLS", 45, "BLS Employment Situation calendar", "Seasonal factors revised"),
    Indicator("ICSA", "Initial unemployment claims", "Employment", "weekly", "claims",
              "SA", "US Department of Labor", 14, "Weekly claims calendar", "Prior week and seasonal revisions"),
    Indicator("A191RL1Q225SBEA", "Real GDP growth", "Economic activity", "quarterly", "% SAAR",
              "SA", "BEA", 120, "GDP advance, second and third estimates", "Successive and comprehensive revisions"),
    Indicator("DTWEXBGS", "Broad dollar index", "Cross-market", "daily", "index Jan 2006=100",
              "NSA", "Federal Reserve", 14, "H.10 publication", "Corrections possible"),
])

Status = Literal["scheduled", "published", "revised", "unavailable"]
Partition = Literal["development", "holdout"]
Kind = Literal["synthetic", "observed"]


@dataclass(frozen=True)
class Release:
    provider: str
    indicator: str
    period: str
    vintage: str
    status: Status
    acquired: datetime
    source: str
    partition: Partition = "development"
    kind: Kind = "observed"
    scheduled: datetime | None = None
    published: datetime | None = None
    actual: str | None = None
    previous: str | None = None
    revised_previous: str | None = None
    consensus: str | None = None
    consensus_source: str | None = None
    consensus_at: datetime | None = None
    publication_verified: bool = False

    def __post_init__(self):
        if self.indicator not in INDICATORS or self.partition not in ("development", "holdout"):
            raise ValueError("unknown macro indicator or partition")
        if self.status not in ("scheduled", "published", "revised", "unavailable") or self.kind not in ("synthetic", "observed"):
            raise ValueError("unknown macro classification")
        for value in (self.provider, self.vintage):
            if not isinstance(value, str) or not re.fullmatch(r"[a-zA-Z0-9._-]{1,64}", value):
                raise ValueError("invalid macro identity")
        if (type(self.publication_verified) is not bool
                or not isinstance(self.source, str) or not 1 <= len(self.source) <= 256):
            raise ValueError("invalid macro provenance")
        period = date.fromisoformat(self.period)
        frequency = INDICATORS[self.indicator].frequency
        if period.isoformat() != self.period or (frequency in ("monthly", "quarterly") and period.day != 1):
            raise ValueError("noncanonical reference period")
        if frequency == "quarterly" and period.month not in (1, 4, 7, 10):
            raise ValueError("noncanonical quarter")
        for key in ("acquired", "scheduled", "published", "consensus_at"):
            if (value := getattr(self, key)) is not None:
                object.__setattr__(self, key, utc(value))
        if self.acquired is None or (self.published is not None and self.published > self.acquired):
            raise ValueError("invalid acquisition chronology")
        has_value = self.status in ("published", "revised")
        if has_value != (self.actual is not None) or (self.status == "scheduled" and self.scheduled is None):
            raise ValueError("invalid release state")
        if self.publication_verified and (not has_value or self.published is None):
            raise ValueError("verified values require publication evidence")
        if not has_value and any(value is not None for value in (self.published, self.previous, self.revised_previous)):
            raise ValueError("unpublished release cannot carry observed values")
        for value in (self.actual, self.previous, self.revised_previous, self.consensus):
            if value is not None:
                number(value)
        if any(x is not None for x in (self.consensus, self.consensus_source, self.consensus_at)):
            if (self.consensus is None or not self.publication_verified or not self.consensus_source
                    or self.consensus_source == self.source or self.consensus_at is None
                    or self.consensus_at >= self.published):
                raise ValueError("independent pre-publication consensus required")

    @property
    def release_id(self):
        return f"{self.provider}:{self.indicator}:{self.period}"

    @property
    def available(self):
        # Acquisition is necessary even if a public release was documented earlier.
        return self.acquired if self.publication_verified else None

    def payload(self):
        result = asdict(self)
        for key, value in result.items():
            if isinstance(value, datetime):
                result[key] = value.isoformat(timespec="microseconds")
        return result


class MacroLedger:
    """Versioned, append-only SQLite records, scoped by partition and knowledge time."""

    def __init__(self, path: Path):
        self.path = path

    def publish(self, rows):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("""CREATE TABLE IF NOT EXISTS macro_release_v1 (
                partition TEXT NOT NULL, release_id TEXT NOT NULL, vintage TEXT NOT NULL,
                known_at TEXT NOT NULL, schema_version INTEGER NOT NULL, digest TEXT NOT NULL,
                payload TEXT NOT NULL, PRIMARY KEY (partition, release_id, vintage)
            )""")
            db.execute("CREATE INDEX IF NOT EXISTS macro_knowledge_v1 ON macro_release_v1(partition, known_at)")
            for row in rows:
                if not isinstance(row, Release):
                    raise ValueError("normalized release required")
                body = encode(row.payload())
                keys = (row.partition, row.release_id, row.vintage)
                values = (row.payload()["acquired"], SCHEMA, checksum(body.encode()), body)
                db.execute("INSERT INTO macro_release_v1 VALUES (?,?,?,?,?,?,?) ON CONFLICT DO NOTHING",
                           (*keys, *values))
                stored = db.execute("""SELECT known_at, schema_version, digest, payload
                    FROM macro_release_v1 WHERE partition=? AND release_id=? AND vintage=?""", keys).fetchone()
                if stored != values:
                    raise ValueError("macro vintage conflict")

    def as_of(self, instant, *, partition: Partition = "development"):
        if partition not in ("development", "holdout"):
            raise ValueError("unknown macro partition")
        instant = utc(instant).isoformat(timespec="microseconds")
        result = []
        with closing(sqlite3.connect(self.path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            for scope, id_, vintage, known, version, digest, body in db.execute("""
                SELECT partition, release_id, vintage, known_at, schema_version, digest, payload
                FROM macro_release_v1 WHERE partition=? AND known_at <= ?
                ORDER BY known_at, release_id, vintage""", (partition, instant)):
                if version != SCHEMA or checksum(body.encode()) != digest:
                    raise ValueError("macro ledger integrity mismatch")
                row = Release(**json.loads(body))
                if (row.partition, row.release_id, row.vintage, row.payload()["acquired"]) != (scope, id_, vintage, known):
                    raise ValueError("macro ledger index mismatch")
                result.append(row)
        return tuple(result)


def fixture_rows():
    data = FIXTURE.read_bytes()
    if checksum(data) != FIXTURE_SHA256:
        raise ValueError("synthetic macro fixture integrity mismatch")
    rows = json.loads(data)
    return tuple(Release(provider="fixture", source="fixtures/macro_development_v1.json",
                         kind="synthetic", **row) for row in rows)


def seed_fixture(path):
    ledger = MacroLedger(path)
    ledger.publish(fixture_rows())
    return ledger


def verified_fixture_as_of(ledger, instant):
    instant = utc(instant)
    expected = {row for row in fixture_rows() if row.partition == "development" and row.acquired <= instant}
    rows = ledger.as_of(instant)
    if set(rows) != expected:
        raise ValueError("unapproved or incomplete macro fixture ledger")
    return rows


def month_before(period, offset):
    day = date.fromisoformat(period)
    year, month = divmod(day.year * 12 + day.month - 1 - offset, 12)
    return date(year, month + 1, min(day.day, monthrange(year, month + 1)[1])).isoformat()


def report_release(row, instant):
    data = row.payload()
    indicator = INDICATORS[row.indicator]
    data.update(release_id=row.release_id, country=indicator.country, institution=indicator.institution,
                availability=row.available.isoformat() if row.available else None,
                delayed=bool(row.scheduled and (
                    row.published > row.scheduled if row.published else
                    row.status == "scheduled" and instant > row.scheduled)),
                point_in_time=row.available is not None)
    return data


def snapshot(rows, instant):
    """Development-only research projection. Later rows never affect earlier snapshots."""
    instant = utc(instant)
    known = sorted((r for r in rows if r.partition == "development" and r.acquired <= instant),
                   key=lambda r: (r.acquired, r.published or r.acquired, r.release_id, r.vintage))
    calendar = {}
    values = {}
    for row in known:
        calendar[row.release_id] = row
        if row.available is not None:
            previous = values.get(row.release_id)
            if previous is None or row.published >= previous.published:
                values[row.release_id] = row
    by_indicator = {key: {} for key in INDICATORS}
    for row in values.values():
        by_indicator[row.indicator][(row.provider, row.period)] = row

    observations, features, missing, stale = {}, [], [], []
    latest = {}
    for indicator, periods in by_indicator.items():
        if not periods:
            missing.append(indicator)
            continue
        row = max(periods.values(), key=lambda r: (r.period, r.acquired, r.provider))
        latest[indicator] = row
        prev = max((r for r in periods.values() if r.provider == row.provider and r.period < row.period),
                   key=lambda r: r.period, default=None)
        age = (instant - row.published).total_seconds()
        is_stale = age > INDICATORS[indicator].stale_days * 86400
        if is_stale:
            stale.append(indicator)
        observations[indicator] = {**report_release(row, instant), "age_seconds": age, "stale": is_stale}
        def feature(name, value, unit, formula, *inputs):
            features.append({"indicator": indicator, "name": name, "value": str(value),
                             "unit": unit, "formula": formula,
                             "inputs": [f"{item.release_id}/{item.vintage}" for item in inputs]})

        with localcontext() as ctx:
            ctx.prec = 50
            current = number(row.actual)
            if prev:
                feature("change", current - number(prev.actual),
                        "percentage points" if INDICATORS[indicator].unit in ("%", "% SAAR") else INDICATORS[indicator].unit,
                        "latest - previous eligible period", row, prev)
            if INDICATORS[indicator].category == "Inflation":
                for name, offset in (("MoM", 1), ("YoY", 12)):
                    base = periods.get((row.provider, month_before(row.period, offset)))
                    if base and number(base.actual) != 0:
                        change = (current / number(base.actual) - 1) * 100
                        feature(name, change.quantize(Decimal("0.000001")), "%",
                                f"(latest / exact {offset}-month lag - 1) * 100", row, base)
            if row.consensus is not None and row.kind == "observed":
                feature("surprise", current - number(row.consensus), INDICATORS[indicator].unit,
                        "actual - independently sourced pre-publication consensus", row)
    long, short = latest.get("DGS10"), latest.get("DGS2")
    if long and short and (long.period, long.provider) == (short.period, short.provider):
        with localcontext() as ctx:
            ctx.prec = 50
            spread = number(long.actual) - number(short.actual)
        features.append({"indicator": "DGS10", "name": "10Y–2Y spread", "value": str(spread),
                         "unit": "percentage points", "formula": "10Y nominal - 2Y nominal, same reference date",
                         "inputs": [f"{r.release_id}/{r.vintage}" for r in (long, short)]})
    return {"as_of": instant.isoformat(), "partition": "development", "observations": observations,
            "features": features, "missing": missing, "stale": stale,
            "status": "unavailable" if not observations else "reduced-evidence" if missing or stale else "available",
            "completeness": {"eligible": len(observations), "registered": len(INDICATORS)},
            "calendar": [report_release(r, instant) for r in calendar.values()],
            "history": [report_release(r, instant) for r in sorted(
                known, key=lambda r: (r.published or r.acquired, r.acquired, r.release_id, r.vintage)
            ) if r.status != "scheduled"],
            "interpretation": None}


def analyst_evidence(report):
    observations = [
        {key: row[key] for key in ("indicator", "actual", "period", "kind", "source", "vintage",
                                  "availability", "point_in_time", "age_seconds", "stale")}
        for row in report["observations"].values()
        if row["kind"] == "synthetic" and row["provider"] == "fixture"
    ]
    if len(observations) != len(report["observations"]):
        raise ValueError("council macro evidence must be approved synthetic development")
    for row in observations:
        row["unit"] = INDICATORS[row["indicator"]].unit
    return {
        "as_of": report["as_of"], "status": report["status"], "partition": "development",
        "observations": observations, "features": report["features"],
        "uncertainty": {"missing": report["missing"], "stale": report["stale"],
                        "limitation": "Synthetic evidence cannot establish gold price effects."},
        "interpretation": None,
    }
