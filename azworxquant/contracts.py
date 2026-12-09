"""Closed hourly bar contract, Decimal wire format, stable content identity."""
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from hashlib import sha256
import json
import re

FIELDS = ("open", "high", "low", "close", "volume")
WIRE_FIELDS = {"schema_version", "source", "symbol", "timeframe", "open_time",
               "close_time", "received_at", *FIELDS}


def canonical_json(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=True, allow_nan=False).encode("utf-8")


def digest(value: object) -> str:
    return "sha256:" + sha256(canonical_json(value)).hexdigest()


def parse_utc(value: str) -> datetime:
    if not isinstance(value, str) or not re.fullmatch(
        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?Z", value
    ):
        raise ValueError("Timestamp must be ISO UTC with Z")
    return datetime.fromisoformat(value[:-1] + "+00:00")


def utc_text(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def decimal_text(value: object) -> str:
    # Bounded plain fixed-point strings; no float, exponent, NaN or infinity.
    if not isinstance(value, str) or not re.fullmatch(r"\d{1,24}(?:\.\d{1,18})?", value):
        raise ValueError("Expected unsigned plain decimal string")
    whole, _, frac = value.partition(".")
    whole = whole.lstrip("0") or "0"
    frac = frac.rstrip("0")
    return whole + ("." + frac if frac else "")


@dataclass(frozen=True, slots=True)
class MarketBar:
    source: str
    symbol: str
    timeframe: str
    open_time: datetime
    close_time: datetime
    received_at: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal

    @classmethod
    def from_wire(cls, row: dict) -> "MarketBar":
        if not isinstance(row, dict) or set(row) != WIRE_FIELDS or row["schema_version"] != "1.0":
            raise ValueError("Invalid MarketBar v1.0 fields")
        if (row["source"], row["symbol"]) not in (("synthetic", "BTC_IDR"), ("indodax", "BTC_IDR"), ("synthetic", "BTC_USDT"), ("binance_vision", "BTC_USDT")) or row["timeframe"] != "1h":
            raise ValueError("Unsupported market scope")
        start, end, receipt = (parse_utc(row[k]) for k in ("open_time", "close_time", "received_at"))
        if start.minute or start.second or start.microsecond or end - start != timedelta(hours=1):
            raise ValueError("Bar must span exactly one UTC-aligned hour")
        if receipt < end:
            raise ValueError("Unclosed bar or invalid receipt timestamp")
        values = [Decimal(decimal_text(row[k])) for k in FIELDS]
        o, h, lo, c, vol = values
        if min(o, h, lo, c) <= 0 or lo > min(o, c) or h < max(o, c) or lo > h or vol < 0:
            raise ValueError("Invalid OHLCV bounds")
        return cls(row["source"], row["symbol"], row["timeframe"], start, end, receipt, *values)

    @property
    def key(self) -> tuple:
        return self.source, self.symbol, self.timeframe, self.open_time

    def to_wire(self) -> dict:
        return {"schema_version": "1.0", "source": self.source, "symbol": self.symbol,
                "timeframe": self.timeframe, "open_time": utc_text(self.open_time),
                "close_time": utc_text(self.close_time), "received_at": utc_text(self.received_at),
                **{k: decimal_text(format(getattr(self, k), "f")) for k in FIELDS}}

    @property
    def event_id(self) -> str:
        row = self.to_wire()
        row.pop("received_at")  # Economic content identity independent of redelivery.
        return digest(row)
