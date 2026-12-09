"""Causal forecast contracts and reproducible, explicitly approved synthetic series."""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import math
from pathlib import Path
import re

from azworxquant.market_data.core import checksum
from azworxquant.v6.ledger import encode

MINUTE = timedelta(minutes=1)
SCENARIOS = ("trend", "sideways", "volatility", "regime-shift", "gaps")
PARTITIONS = ("development", "holdout")
APPROVAL = Path(__file__).resolve().parents[2] / "fixtures" / "forecast_lab_v1.json"
# Digest of the reviewed manifest. Editing the manifest cannot grant new outbound permission.
APPROVAL_SHA256 = "e90651d8680e5bfd394e7f5a105e45ce80aea043c55e3c53da7b17dba0ab19fb"


@dataclass(frozen=True)
class Observation:
    start: datetime
    available_at: datetime
    close: float


def utc(value: datetime):
    if not isinstance(value, datetime) or value.utcoffset() != timedelta(0):
        raise ValueError("forecast timestamps must use UTC")
    return value


def numeric(value):
    if type(value) not in (int, float) or not -1e9 <= value <= 1e9 or not math.isfinite(value):
        raise ValueError("invalid bounded forecast number")
    return float(value)


def synthetic_series(scenario, partition):
    if scenario not in SCENARIOS or partition not in PARTITIONS:
        raise ValueError("unrecognized synthetic scenario or partition")
    epoch = datetime(2025, 1, 1 if partition == "development" else 2, tzinfo=timezone.utc)
    rows = []
    offset = 31 if partition == "holdout" else 0
    for i in range(36):
        if scenario == "gaps" and i in (10, 11, 24):
            continue
        phase = (i * 17 + offset) % 11 - 5
        cents = {
            "trend": 190000 + i * 12 + phase,
            "sideways": 190000 + phase * 5,
            "volatility": 190000 + phase * (2 if i < 18 else 30),
            "regime-shift": 190000 + i * 9 if i < 18 else 191000 - i * 14,
            "gaps": 190000 + i * 7 + phase,
        }[scenario]
        start = epoch + MINUTE * i
        rows.append(Observation(start, start + MINUTE, cents / 100))
    return tuple(rows)


def series_digest(rows):
    return checksum(encode([(row.start.isoformat(), row.available_at.isoformat(), row.close)
                            for row in rows]).encode())


def approved_dev_digests():
    import json

    raw = APPROVAL.read_bytes().replace(b"\r\n", b"\n")
    if checksum(raw) != APPROVAL_SHA256:
        raise ValueError("forecast fixture approval manifest failed verification")
    return json.loads(raw)["development"]


@dataclass(frozen=True)
class ForecastRequest:
    provider: str
    model: str
    scenario: str
    partition: str
    dataset_sha256: str
    window: tuple[Observation, ...]
    origin: datetime
    horizon: int
    quantiles: tuple[float, ...] = ()
    features: tuple[str, ...] = ("close",)
    frequency_seconds: int = 60
    execution: str = "local"
    point_statistic: str = "mean"

    def __post_init__(self):
        object.__setattr__(self, "window", tuple(self.window))
        object.__setattr__(self, "quantiles", tuple(self.quantiles))
        object.__setattr__(self, "features", tuple(self.features))
        if any(not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:/@-]{0,127}", value)
               for value in (self.provider, self.model)):
            raise ValueError("invalid forecast provider or model ID")
        if (self.scenario not in SCENARIOS or self.partition not in PARTITIONS
                or not isinstance(self.dataset_sha256, str) or not re.fullmatch(r"[0-9a-f]{64}", self.dataset_sha256)):
            raise ValueError("invalid forecast dataset provenance")
        if self.features != ("close",) or type(self.frequency_seconds) is not int or self.frequency_seconds != 60:
            raise ValueError("only closed M1 close observations are supported; volume is unavailable")
        if self.execution not in ("local", "remote", "mock", "statistical"):
            raise ValueError("invalid forecast execution mode")
        if self.point_statistic not in ("mean", "median"):
            raise ValueError("invalid point statistic")
        if type(self.horizon) is not int or not 1 <= self.horizon <= 16 or not 2 <= len(self.window) <= 512:
            raise ValueError("invalid context or horizon")
        if (len(self.quantiles) > 9 or any(not 0 < numeric(q) < 1 for q in self.quantiles)
                or tuple(sorted(set(self.quantiles))) != self.quantiles):
            raise ValueError("invalid quantile levels")
        utc(self.origin)
        for i, row in enumerate(self.window):
            numeric(row.close)
            start, available = utc(row.start), utc(row.available_at)
            if start.second or start.microsecond or not start + MINUTE <= available <= self.origin:
                raise ValueError("forecast window contains unclosed or future observations")
            if i and (start - self.window[i - 1].start != MINUTE or
                      available < self.window[i - 1].available_at):
                raise ValueError("forecast window is not contiguous and causal")
        if self.origin != self.window[-1].available_at:
            raise ValueError("origin must match last observation availability")

    def authorize_remote(self):
        if self.partition != "development" or self.execution not in ("remote", "mock"):
            raise ValueError("remote forecast requires approved synthetic development input")
        dataset = synthetic_series(self.scenario, self.partition)
        if (approved_dev_digests().get(self.scenario) != self.dataset_sha256
                or series_digest(dataset) != self.dataset_sha256
                or self.window not in tuple(dataset[i:i + len(self.window)]
                                            for i in range(len(dataset) - len(self.window) + 1))):
            raise ValueError("unapproved or fabricated forecast provenance")


@dataclass(frozen=True)
class ForecastValues:
    points: tuple[float, ...]
    quantiles: tuple[tuple[float, tuple[float, ...]], ...] = ()
    revision: str | None = None


def validate_values(request, points, quantiles=(), revision=None):
    points = tuple(map(numeric, points))
    quantiles = tuple((level, tuple(map(numeric, values))) for level, values in quantiles)
    if len(points) != request.horizon or any(len(values) != request.horizon for _, values in quantiles):
        raise ValueError("forecast horizon mismatch")
    if tuple(level for level, _ in quantiles) != request.quantiles:
        raise ValueError("forecast quantile levels mismatch")
    if any(low > high for (_, lower), (_, upper) in zip(quantiles, quantiles[1:])
           for low, high in zip(lower, upper)):
        raise ValueError("forecast quantiles cross")
    return ForecastValues(points, quantiles, revision)
