"""Read-only candle capture ledger over the existing archive provider and bar contract."""

from contextlib import closing
from datetime import timedelta
from io import BytesIO
import json
from pathlib import Path
import sqlite3
from zipfile import ZipFile

from azworxquant.market_data.core import QualityError, RawStore, checksum, reconcile
from azworxquant.market_data.providers import BASE, BinanceVisionProvider, filename, month_bounds
from azworxquant.v6.ledger import encode

MAX_DATABASE = 16 * 1024 * 1024


def fixture_archive(month):
    start, end = month_bounds(month)
    scale = 1_000_000 if start.year >= 2025 else 1000
    buffer = BytesIO()
    with ZipFile(buffer, "w") as archive:
        from zipfile import ZipInfo

        rows = []
        for i in range((end - start) // timedelta(hours=1)):
            at = int(start.timestamp()) * scale + i * 3600 * scale
            opened = 100000 + i % 37 - i % 17
            rows.append(",".join(map(str, (at, opened, opened + 3, opened - 2, opened + 1,
                                           "0.125", at + 3600 * scale - 1, 0, 1, 0, 0, 0))))
        archive.writestr(ZipInfo(filename(month)[:-4] + ".csv"), "\n".join(rows))
    return buffer.getvalue()


def connection(path: Path, *, read_only=False):
    if (path.is_symlink() or any(path.with_name(path.name + s).is_symlink() for s in ("-journal", "-wal", "-shm"))
            or (path.exists() and path.stat().st_size >= MAX_DATABASE)):
        raise ValueError("unsafe market ledger")
    db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True) if read_only else sqlite3.connect(path)
    db.execute("PRAGMA trusted_schema=OFF")
    return db


def has_captures(db):
    return db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='captures'").fetchone() is not None


def ingest(root, month, *, fixture=False, clock=None):
    start, end = month_bounds(month)
    projected = root / "market-candles.sqlite"
    source = "synthetic" if fixture else "binance_vision"
    if projected.exists():
        with closing(connection(projected, read_only=True)) as db:
            prior = (db.execute("SELECT receipt FROM captures WHERE source=? AND month=?", (source, month)).fetchone()
                     if has_captures(db) else None)
        if prior:
            snapshot(root, source, month)
            return {"receipt": prior[0], "status": "already_captured"}
    raw = RawStore(root / "market-receipts")
    if fixture:
        blob = fixture_archive(month)

        def transport(url, _limit):
            return (f"{checksum(blob)}  {filename(month)}\n".encode()
                    if url.endswith(".CHECKSUM") else blob)

        provider = BinanceVisionProvider(raw, fixture_transport=transport, clock=clock)
    else:
        provider = BinanceVisionProvider(raw, clock=clock)
    key = provider.collect_month(month)
    receipt = raw.read(key)
    rows = reconcile(raw, [key], start, end)
    bars = [row.bar.to_wire() for row in rows]
    digest = checksum(encode(bars).encode())
    with closing(connection(projected)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("""CREATE TABLE IF NOT EXISTS captures
            (source TEXT, month TEXT, receipt TEXT, acquired TEXT, payload_sha TEXT, content_sha TEXT,
             PRIMARY KEY(source, month))""")
        db.execute("""CREATE TABLE IF NOT EXISTS candles
            (source TEXT, month TEXT, opened TEXT, payload TEXT, PRIMARY KEY(source, month, opened))""")
        inserted = db.execute("INSERT OR IGNORE INTO captures VALUES (?,?,?,?,?,?)",
                              (source, month, key, receipt.received_at.isoformat(), checksum(receipt.payload), digest))
        if inserted.rowcount:
            db.executemany("INSERT INTO candles VALUES (?,?,?,?)",
                           [(source, month, bar["open_time"], encode(bar)) for bar in bars])
        else:
            key, = db.execute("SELECT receipt FROM captures WHERE source=? AND month=?", (source, month)).fetchone()
    return {"receipt": key, "status": "captured" if inserted.rowcount else "already_captured", "candles": len(bars)}


def snapshot(root, source="synthetic", month=None):
    path = root / "market-candles.sqlite"
    data = {"instrument": "BTC/USDT", "venue": "Binance Spot" if source == "binance_vision" else "Synthetic fixture",
            "source": source, "kind": "historical-candles" if source == "binance_vision" else "synthetic",
            "status": "unavailable", "history": [], "candles": [],
            "bid": None, "ask": None, "spread": None, "historical_replay_eligible": False,
            "reference": BASE, "live_streaming": False}
    if source not in ("synthetic", "binance_vision"):
        raise ValueError("unknown market source")
    if not path.exists() and not path.is_symlink():
        return data
    with closing(connection(path, read_only=True)) as db:
        if not has_captures(db):
            return data
        captures = db.execute("""SELECT month, receipt, acquired, payload_sha, content_sha
                                 FROM captures WHERE source=? ORDER BY month DESC""", (source,)).fetchall()
        if not captures:
            return data
        selected = next((r for r in captures if month is None or r[0] == month), None)
        if selected is None:
            raise ValueError("market month unavailable")
        month, key, acquired, payload_sha, content_sha = selected
        rows = db.execute("""SELECT opened,payload FROM candles WHERE source=? AND month=?
                             ORDER BY opened""", (source, month)).fetchall()
    raw_store = RawStore(root / "market-receipts")
    receipt = raw_store.read(key)
    normalized = [row.bar.to_wire() for row in reconcile(raw_store, [key], *month_bounds(month))]
    bars = [json.loads(payload) for _, payload in rows]
    if (acquired != receipt.received_at.isoformat() or checksum(receipt.payload) != payload_sha
            or checksum(encode(bars).encode()) != content_sha or bars != normalized
            or any(bar["source"] != source or bar["open_time"] != opened for (opened, _), bar in zip(rows, bars))):
        raise QualityError("market ledger provenance mismatch")
    return {**data, "status": "verified", "month": month, "receipt": key, "payload_sha256": payload_sha,
            "acquired": acquired, "candles": bars, "latest": bars[-1],
            "quality": "complete closed UTC hours", "freshness": "historical archive",
            "history": [{"month": r[0], "receipt": r[1], "acquired": r[2]} for r in captures]}


def event_eligibility(market, economic):
    """External market/macro pairing remains unavailable in this capture contract."""
    return {"eligible": False, "reason": "synthetic_and_observed_must_remain_separate"
            if (market.get("kind") == "synthetic") != (economic.get("kind") == "synthetic") else
            "historical_market_event_admission_unavailable"}
