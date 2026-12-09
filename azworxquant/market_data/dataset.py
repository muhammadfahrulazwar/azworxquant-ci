"""Immutable dataset publication; exact decimal strings are never cast to float."""
from datetime import datetime
from importlib.metadata import version, PackageNotFoundError
import json
from pathlib import Path
import tempfile

from ..contracts import canonical_json, parse_utc, utc_text
from ..replay import strict_object
from .core import (DataError, GateBlocked, RawStore, StorageError, checksum, publish,
                   reconcile, replay_hash, validate_range)

DUCKDB_VERSION = "1.4.4"
COLUMNS = ("schema_version", "source", "symbol", "timeframe", "open_time", "close_time",
           "received_at", "open", "high", "low", "close", "volume", "event_id", "raw_id")


def hex_id(key):
    if not isinstance(key, str) or len(key) != 64 or any(c not in "0123456789abcdef" for c in key):
        raise StorageError("Invalid content address")
    return key


def wire(rows):
    return [dict(item.bar.to_wire(), event_id=item.bar.event_id, raw_id=item.raw_id) for item in rows]


def connection():
    try:
        if version("duckdb") != DUCKDB_VERSION:
            raise GateBlocked("Unexpected DuckDB version")
        import duckdb
    except (PackageNotFoundError, ImportError) as exc:
        raise GateBlocked("Pinned DuckDB not installed") from exc
    return duckdb.connect(":memory:", config={
        "autoinstall_known_extensions": "false", "autoload_known_extensions": "false",
        "allow_unsigned_extensions": "false", "threads": "1"})


class DatasetStore:
    """One immutable manifest per ordered capture set; no mutable latest pointer.
    Unpublished Parquet objects are harmless orphans, never admitted by globbing.
    """
    def __init__(self, raw: RawStore):
        self.raw = raw
        self.root = raw.root

    def _manifest_path(self, key):
        return self.root / "manifests" / (hex_id(key) + ".json")

    def _object_path(self, source, day, key, symbol="BTC_IDR"):
        if (source, symbol) not in (("synthetic","BTC_IDR"), ("synthetic","BTC_USDT"), ("binance_vision","BTC_USDT")):
            raise StorageError("Unknown dataset source")
        if datetime.strptime(day, "%Y-%m-%d").date().isoformat() != day:
            raise StorageError("Invalid partition day")
        return self.root / "parquet" / source / symbol / "1h" / day / (hex_id(key) + ".parquet")

    def _write_partition(self, rows):
        # VARCHAR preserves the entire 24+18 digit MarketBar contract; DuckDB
        # DECIMAL max precision is 38. Numeric queries need explicit exact casts.
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "batch.parquet"
            db = connection()
            try:
                fields = ", ".join('"' + c + '" VARCHAR NOT NULL' for c in COLUMNS)
                db.execute("CREATE TABLE bars (" + fields + ")")
                db.executemany("INSERT INTO bars VALUES (" + ", ".join("?" for _ in COLUMNS) + ")",
                               [tuple(row[c] for c in COLUMNS) for row in rows])
                # Path generated locally, quoted as SQL string literal.
                literal = "'" + str(path).replace("'", "''") + "'"
                db.execute("COPY (SELECT * FROM bars ORDER BY open_time) TO " + literal + " (FORMAT PARQUET)")
                return path.read_bytes()
            finally:
                db.close()

    def build(self, keys, start, end, *, code_sha, config_sha):
        hex_id(code_sha)
        hex_id(config_sha)
        keys = tuple(keys)
        rows = reconcile(self.raw, keys, start, end)
        source = rows[0].bar.source
        symbol = rows[0].bar.symbol
        if source == "binance_vision":
            from .providers import require_access
            require_access()
        if source == "indodax":
            self.raw.require_public()
            # Dependency security approval has not been implemented. Do not
            # activate real datasets through a merely installed candidate.
            raise GateBlocked("Production storage dependency approval pending")
        partitions = {}
        for row in wire(rows):
            partitions.setdefault(row["open_time"][:10], []).append(row)
        entries = []
        for day, group in sorted(partitions.items()):
            payload = self._write_partition(group)
            key = checksum(payload)
            publish(self._object_path(source, day, key, symbol), payload)
            entries.append({"day": day, "sha256": key, "rows": len(group)})
        manifest = {"schema": 1, "source": source, "synthetic": source == "synthetic",
                    "symbol": symbol, "timeframe": "1h", "start": utc_text(start),
                    "end": utc_text(end), "count": len(rows), "missing_ranges": [],
                    "decimal_encoding": "canonical fixed-point text, max 24+18 digits",
                    "availability": "historical receipt only; no original publication claim",
                    "rights": ("Binance Vision CC BY-NC-SA 4.0; private noncommercial historical research" if source == "binance_vision" else "synthetic fixture only"), "code_sha256": code_sha, "config_sha256": config_sha,
                    "duckdb": DUCKDB_VERSION, "receipt_ids": list(keys),
                    "replay_hash": replay_hash(rows), "partitions": entries}
        data = canonical_json(manifest)
        key = checksum(data)
        publish(self._manifest_path(key), data)
        return key

    def verify(self, key):
        try:
            data = self._manifest_path(key).read_bytes()
            if checksum(data) != key:
                raise StorageError("Manifest checksum mismatch")
            m = json.loads(data, object_pairs_hook=strict_object)
            if canonical_json(m) != data or m["schema"] != 1 or m["symbol"] not in ("BTC_IDR","BTC_USDT") or m["timeframe"] != "1h":
                raise StorageError("Invalid manifest")
            if m["source"] not in ("synthetic","binance_vision") or m["synthetic"] is not (m["source"] == "synthetic") or m["missing_ranges"] != []:
                raise StorageError("Unapproved manifest scope")
            if m["source"] == "binance_vision":
                from .providers import require_access
                require_access()
            hex_id(m["code_sha256"])
            hex_id(m["config_sha256"])
            start, end = parse_utc(m["start"]), parse_utc(m["end"])
            validate_range(start, end, max_hours=24*366)
            replay = reconcile(self.raw, m["receipt_ids"], start, end)
            if any((row.bar.source,row.bar.symbol)!=(m["source"],m["symbol"]) for row in replay):
                raise StorageError("Manifest market mismatch")
            if m["count"] != len(replay) or m["replay_hash"] != replay_hash(replay):
                raise StorageError("Replay provenance mismatch")
            expected = wire(replay)
            actual = []
            db = connection()
            try:
                for part in m["partitions"]:
                    path = self._object_path(m["source"], part["day"], part["sha256"], m["symbol"])
                    payload = path.read_bytes()
                    if checksum(payload) != part["sha256"]:
                        raise StorageError("Parquet checksum mismatch")
                    # Query the verified bytes in a private temporary directory,
                    # not the mutable original path (avoids check/read race).
                    with tempfile.TemporaryDirectory() as d:
                        snapshot = Path(d) / "verified.parquet"
                        snapshot.write_bytes(payload)
                        cursor = db.execute("SELECT * FROM read_parquet(?) ORDER BY open_time", [str(snapshot)])
                        if tuple(c[0] for c in cursor.description) != COLUMNS:
                            raise StorageError("Unexpected Parquet columns")
                        group = [dict(zip(COLUMNS, row)) for row in cursor.fetchall()]
                        if len(group) != part["rows"] or any(row["open_time"][:10] != part["day"] for row in group):
                            raise StorageError("Partition mismatch")
                        actual.extend(group)
            finally:
                db.close()
            if actual != expected:
                raise StorageError("Parquet content differs from raw replay")
            return m, tuple(actual)
        except DataError:
            raise
        except Exception as exc:
            raise StorageError("Dataset verification failed") from exc

    def query(self, key, start, end):
        validate_range(start, end, max_hours=24*366)
        manifest, rows = self.verify(key)
        if not parse_utc(manifest["start"]) <= start < end <= parse_utc(manifest["end"]):
            raise StorageError("Query outside verified coverage")
        # Fixed allowlisted time-range query only, no arbitrary SQL.
        return tuple(row for row in rows if utc_text(start) <= row["open_time"] < utc_text(end))
