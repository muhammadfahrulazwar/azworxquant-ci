"""Bounded, Decimal-safe market data primitives. Fixture and real data never mix."""
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from hashlib import sha256
import base64
import json
import os
from pathlib import Path
import tempfile
from typing import Iterable

from ..contracts import MarketBar, canonical_json, decimal_text, digest, parse_utc, utc_text
from ..replay import strict_object

HOUR = timedelta(hours=1)
MAX_HOURS = 24 * 31
MAX_BYTES = 2 * 1024 * 1024
MAX_RECEIPTS = 4096
HISTORY = "/tradingview/history_v2"
CHANNEL = "chart:tick-btcidr"
ARCHIVE = "binance-vision:spot/monthly/klines/BTCUSDT/1h"


class DataError(ValueError):
    """Base for fail-closed data failures."""


class GateBlocked(DataError):
    pass


class PayloadError(DataError):
    pass


class QualityError(DataError):
    pass


class StorageError(DataError):
    pass


class TransportError(DataError):
    pass


def utc(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise DataError("UTC-aware datetime required")
    return value.astimezone(timezone.utc)


def hour(value: datetime) -> datetime:
    value = utc(value)
    if value.minute or value.second or value.microsecond:
        raise DataError("UTC hour alignment required")
    return value


def validate_range(start: datetime, end: datetime, *, max_hours=MAX_HOURS) -> None:
    hour(start)
    hour(end)
    if not timedelta(0) < end - start <= max_hours * HOUR:
        raise DataError("Range exceeds bounded whole-hour budget")


def checksum(data: bytes) -> str:
    return sha256(data).hexdigest()


def _reject_constant(value):
    raise ValueError("Non-finite JSON number")


def decode(payload: bytes):
    if not isinstance(payload, bytes) or len(payload) > MAX_BYTES:
        raise PayloadError("Invalid or oversized response")
    try:
        return json.loads(payload.decode("utf-8"), parse_float=Decimal,
                          object_pairs_hook=strict_object, parse_constant=_reject_constant)
    except (UnicodeError, ValueError, RecursionError) as exc:
        raise PayloadError("Malformed JSON") from exc


def fixed(value) -> str:
    if isinstance(value, bool) or not isinstance(value, (str, int, Decimal)):
        raise PayloadError("Not an exact decimal")
    if isinstance(value, Decimal):
        if not value.is_finite() or value.is_signed() or value.adjusted() > 23 or value.as_tuple().exponent < -18 or value.as_tuple().exponent > 24:
            raise PayloadError("Decimal outside contract")
        value = format(value, "f")
    try:
        return decimal_text(str(value))
    except ValueError as exc:
        raise PayloadError("Invalid decimal") from exc


def epoch_seconds(value) -> datetime:
    # Endpoint-specific seconds; never guess units by magnitude.
    if type(value) is not int or not 0 <= value <= 253402300799:
        raise PayloadError("Expected integer Unix seconds")
    try:
        return datetime.fromtimestamp(value, timezone.utc)
    except (ValueError, OverflowError, OSError) as exc:
        raise PayloadError("Timestamp out of range") from exc


def _sync_dir(path: Path) -> None:
    if os.name == "posix":
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def publish(path: Path, content: bytes) -> None:
    """No-clobber atomic publication on a local filesystem supporting hard links."""
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
            tmp = Path(f.name)
            try:
                f.write(content)
                f.flush()
                os.fsync(f.fileno())
            except BaseException:
                f.close()
                tmp.unlink(missing_ok=True)
                raise
        try:
            try:
                os.link(tmp, path)
            except FileExistsError:
                if path.read_bytes() != content:
                    raise StorageError("Immutable object collision")
            _sync_dir(path.parent)
        finally:
            tmp.unlink(missing_ok=True)
    except OSError as exc:
        raise StorageError("Atomic publication failed") from exc


@dataclass(frozen=True)
class SourceApproval:
    """External audit references, not a rights determination by software.

    Default is blocked. Never populate using fictional evidence. Before enabling
    real access an independent reviewer must verify both written permission for
    collection/storage and timestamp/volume/closed-candle semantics.
    """
    rights_ref: str = ""
    semantics_ref: str = ""
    reviewed_by: str = ""

    def require(self) -> None:
        if not all(isinstance(x, str) and x.strip()
                   for x in (self.rights_ref, self.semantics_ref, self.reviewed_by)):
            raise GateBlocked("Real data rights/semantics approval absent")


@dataclass(frozen=True)
class Receipt:
    origin: str
    endpoint: str
    request: dict
    received_at: datetime
    status: int
    payload: bytes

    def record(self) -> dict:
        if self.origin not in ("fixture", "public") or self.endpoint not in (HISTORY, CHANNEL, ARCHIVE):
            raise DataError("Unknown source or endpoint")
        if type(self.status) is not int or not 100 <= self.status <= 599:
            raise DataError("Invalid status")
        if not isinstance(self.payload, bytes) or len(self.payload) > MAX_BYTES:
            raise PayloadError("Invalid or oversized response")
        if self.endpoint == HISTORY:
            if set(self.request) != {"symbol", "tf", "from", "to"} or self.request["symbol"] != "BTCIDR" or self.request["tf"] != "60":
                raise DataError("Invalid history request")
            validate_range(epoch_seconds(self.request["from"]), epoch_seconds(self.request["to"]))
        elif self.endpoint == ARCHIVE:
            from .providers import validate_archive_request
            validate_archive_request(self.request, self.payload)
        elif self.request != {"channel": CHANNEL}:
            raise DataError("Invalid stream request")
        return {"schema": 1, "origin": self.origin, "endpoint": self.endpoint,
                "request": dict(self.request), "received_at": utc_text(utc(self.received_at)),
                "status": self.status, "payload_sha256": checksum(self.payload),
                "payload_base64": base64.b64encode(self.payload).decode("ascii")}


class RawStore:
    def __init__(self, root: Path, approval: SourceApproval = SourceApproval()):
        self.root = Path(root)
        self.approval = approval

    def require_public(self):
        self.approval.require()
        if os.environ.get("AQ_MODE", "paper") != "paper":
            raise GateBlocked("Non-paper mode")

    def require_archive(self, endpoint):
        if endpoint != ARCHIVE:
            raise GateBlocked("Indodax legacy adapter inactive")
        from .providers import require_research
        require_research()

    def put(self, receipt: Receipt) -> str:
        if receipt.origin == "public":
            self.require_archive(receipt.endpoint)
        data = canonical_json(receipt.record())
        key = checksum(data)
        publish(self.root / "raw" / (key + ".json"), data)
        return key

    def read(self, key: str) -> Receipt:
        if not isinstance(key, str) or len(key) != 64 or any(c not in "0123456789abcdef" for c in key):
            raise StorageError("Invalid receipt hash")
        try:
            data = (self.root / "raw" / (key + ".json")).read_bytes()
            if checksum(data) != key:
                raise StorageError("Receipt checksum mismatch")
            obj = json.loads(data, object_pairs_hook=strict_object)
            payload = base64.b64decode(obj["payload_base64"], validate=True)
            if checksum(payload) != obj["payload_sha256"]:
                raise StorageError("Payload checksum mismatch")
            receipt = Receipt(obj["origin"], obj["endpoint"], obj["request"],
                              parse_utc(obj["received_at"]), obj["status"], payload)
            if receipt.origin == "public":
                self.require_archive(receipt.endpoint)
            if canonical_json(receipt.record()) != data:
                raise StorageError("Noncanonical receipt")
            return receipt
        except (OSError, KeyError, TypeError, ValueError) as exc:
            if isinstance(exc, DataError):
                raise
            raise StorageError("Unreadable receipt") from exc

    def quarantine(self, reason: str, keys: Iterable[str]) -> str:
        record = {"schema": 1, "reason": reason, "receipts": sorted(set(keys))}
        data = canonical_json(record)
        key = checksum(data)
        publish(self.root / "quarantine" / (key + ".json"), data)
        return key


@dataclass(frozen=True)
class Observed:
    bar: MarketBar
    raw_id: str


def normalize(store: RawStore, key: str) -> tuple[Observed, ...]:
    """Assumed fixture schema: Time=open UTC seconds, Volume=BTC.

    Real source is gated until those endpoint-specific assumptions are verified.
    The request interval is [from,to); a boundary candle at to is discarded.
    """
    raw = store.read(key)
    if raw.endpoint == ARCHIVE:
        from .providers import normalize_archive
        return normalize_archive(raw, key)
    if raw.endpoint != HISTORY or raw.status != 200:
        raise PayloadError("Not a successful history receipt")
    start, end = (epoch_seconds(raw.request[k]) for k in ("from", "to"))
    rows = decode(raw.payload)
    if not isinstance(rows, list) or len(rows) > MAX_HOURS + 1:
        raise PayloadError("Expected bounded history array")
    result = []
    last = None
    for row in rows:
        if not isinstance(row, dict) or set(row) != {"Time", "Open", "High", "Low", "Close", "Volume"}:
            raise PayloadError("Unexpected history schema")
        opened = epoch_seconds(row["Time"])
        if opened.minute or opened.second or opened.microsecond:
            raise PayloadError("Unaligned history timestamp")
        if last is not None and opened < last:
            raise QualityError("History timestamp regression")
        last = opened
        if not start <= opened <= end:
            raise QualityError("History outside requested interval")
        if opened == end or opened + HOUR > raw.received_at:
            continue
        try:
            bar = MarketBar.from_wire({
                "schema_version": "1.0", "source": "synthetic" if raw.origin == "fixture" else "indodax",
                "symbol": "BTC_IDR", "timeframe": "1h", "open_time": utc_text(opened),
                "close_time": utc_text(opened + HOUR), "received_at": utc_text(raw.received_at),
                **{k.lower(): fixed(row[k]) for k in ("Open", "High", "Low", "Close", "Volume")},
            })
        except ValueError as exc:
            raise PayloadError("Invalid OHLCV") from exc
        result.append(Observed(bar, key))
    return tuple(result)


def missing_ranges(start: datetime, end: datetime, observed: Iterable[Observed]) -> list[tuple[datetime, datetime]]:
    validate_range(start, end, max_hours=24*366)
    present = {item.bar.open_time for item in observed}
    gaps = []
    cursor = start
    while cursor < end:
        if cursor in present:
            cursor += HOUR
            continue
        gap = cursor
        while cursor < end and cursor not in present:
            cursor += HOUR
        gaps.append((gap, cursor))
    return gaps


def reconcile(store: RawStore, keys: Iterable[str], start: datetime, end: datetime,
              *, complete: bool = True) -> tuple[Observed, ...]:
    """Replay explicit capture order; backfilled event times may be older.
    First receipt wins only for identical economic content. No silent revisions.
    """
    validate_range(start, end, max_hours=24*366)
    seen = {}
    last_receipt = None
    source = None
    keys = tuple(keys)
    if len(keys) > MAX_RECEIPTS:
        raise QualityError("Receipt budget exceeded")
    origin = None
    endpoint = None
    try:
        for key in keys:
            raw = store.read(key)
            if origin is not None and raw.origin != origin:
                raise QualityError("Mixed fixture and public receipts")
            origin = raw.origin
            if endpoint is not None and raw.endpoint != endpoint:
                raise QualityError("Mixed provider endpoints")
            endpoint = raw.endpoint
            if last_receipt is not None and raw.received_at < last_receipt:
                raise QualityError("Receipt timestamp regression")
            last_receipt = raw.received_at
            if raw.endpoint not in (HISTORY, ARCHIVE):
                raise QualityError("Non-history receipt in dataset")
            for item in normalize(store, key):
                bar = item.bar
                if source is not None and source != bar.key[:3]:
                    raise QualityError("Mixed fixture and public sources")
                source = bar.key[:3]
                if not start <= bar.open_time < end:
                    raise QualityError("Bar outside dataset range")
                old = seen.get(bar.key)
                if old and old.bar.event_id != bar.event_id:
                    raise QualityError("Conflicting bar revision")
                if old is None:
                    seen[bar.key] = item
        rows = tuple(sorted(seen.values(), key=lambda x: x.bar.open_time))
        if complete and missing_ranges(start, end, rows):
            raise QualityError("Missing bars; dataset not admitted")
        return rows
    except DataError as exc:
        store.quarantine(str(exc), keys)
        raise


def replay_hash(rows: Iterable[Observed]) -> str:
    return digest([{"raw_id": row.raw_id, "event_id": row.bar.event_id,
                    **row.bar.to_wire()} for row in rows])
