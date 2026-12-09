"""Restart a fixture simulation from its input and reconcile durable fill checkpoints."""
from contextlib import closing
from dataclasses import asdict
from decimal import Decimal
import json
from pathlib import Path
import sqlite3

from azworxquant.market_data.core import checksum
from azworxquant.v6.backtest import FIXTURE
from azworxquant.v6.candles import TIMEFRAMES
from azworxquant.v6.rc10 import PIN, require_environment, run
from azworxquant.v6.scalping import FEE, START_CASH
from azworxquant.v6.structure import MarketStructure


def encode(value):
    return json.dumps(value, default=str, sort_keys=True, separators=(",", ":"))


def read_completed(db, run_id):
    row = db.execute("""SELECT r.manifest,r.evidence,i.digest FROM simulation_run r
        LEFT JOIN simulation_integrity i ON i.run_id=r.id WHERE r.id=?""", (run_id,)).fetchone()
    if (not row or not row[1] or checksum(row[0].encode()) != run_id
            or checksum(encode([row[0], row[1]]).encode()) != row[2]):
        raise ValueError("completed simulation evidence is missing or fails integrity verification")
    return tuple(map(json.loads, row[:2]))


class Ledger:
    """Each fill, resulting cash and resulting position share one committed row."""

    def __init__(self, db: sqlite3.Connection, manifest: dict, *, fee=FEE, quantity=Decimal(1)):
        self.db = db
        self.fee, self.quantity = fee, quantity
        text = encode(manifest)
        self.run_id = checksum(text.encode())
        db.execute("PRAGMA foreign_keys = ON")
        with db:
            db.execute("""CREATE TABLE IF NOT EXISTS simulation_run (
                id TEXT PRIMARY KEY, manifest TEXT NOT NULL, evidence TEXT
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS simulation_fill (
                run_id TEXT NOT NULL REFERENCES simulation_run(id),
                ordinal INTEGER NOT NULL, transition TEXT NOT NULL,
                PRIMARY KEY (run_id, ordinal)
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS simulation_integrity (
                run_id TEXT PRIMARY KEY REFERENCES simulation_run(id), digest TEXT NOT NULL
            )""")
            db.execute("INSERT OR IGNORE INTO simulation_run VALUES (?, ?, NULL)", (self.run_id, text))
        if db.execute("SELECT manifest FROM simulation_run WHERE id = ?", (self.run_id,)).fetchone() != (text,):
            raise ValueError("simulation manifest mismatch")
        self.transitions = []
        self.cash = START_CASH
        self.flat = True

    def record(self, fill: dict, cash: Decimal, flat: bool) -> None:
        buy = self.flat
        price = Decimal(fill["price"])
        delta = (-price if buy else price) * self.quantity
        if (fill["side"] != ("BUY" if buy else "SELL") or flat == self.flat
                or Decimal(fill["fee"]) != self.fee or self.cash + delta - self.fee != cash
                or not cash.is_finite() or cash < 0):
            raise ValueError("invalid fill, cash or position transition")
        if self.transitions and fill["quote_sequence"] <= self.transitions[-1]["fill"]["quote_sequence"]:
            raise ValueError("non-monotonic fill checkpoint")
        transition = {"fill": fill, "cash_usd": str(cash), "flat": flat}
        ordinal = len(self.transitions) + 1
        encoded = encode(transition)
        with self.db:
            self.db.execute("""
                INSERT OR IGNORE INTO simulation_fill
                SELECT id, ?, ? FROM simulation_run WHERE id = ? AND evidence IS NULL
            """, (ordinal, encoded, self.run_id))
            stored = self.db.execute(
                "SELECT transition FROM simulation_fill WHERE run_id = ? AND ordinal = ?",
                (self.run_id, ordinal),
            ).fetchone()
            if stored != (encoded,):
                raise ValueError("fill checkpoint reconciliation failed")
        self.transitions.append(transition)
        self.cash, self.flat = cash, flat

    def complete(self, result: dict, features: list, bars: list, *, extra=None) -> None:
        if (result["fills"] != [row["fill"] for row in self.transitions]
                or Decimal(result["cash_usd"]) != self.cash or result["flat"] != self.flat):
            raise ValueError("final replay state does not reconcile")
        evidence = encode({"replay": result, "structure": features, "bars": bars, **(extra or {})})
        with self.db:
            digest = checksum(encode([self.db.execute(
                "SELECT manifest FROM simulation_run WHERE id=?", (self.run_id,),
            ).fetchone()[0], evidence]).encode())
            self.db.execute("""INSERT OR IGNORE INTO simulation_integrity
                SELECT id, ? FROM simulation_run WHERE id=? AND evidence IS NULL""",
                (digest, self.run_id))
            if self.db.execute("SELECT digest FROM simulation_integrity WHERE run_id=?",
                               (self.run_id,)).fetchone() != (digest,):
                raise ValueError("simulation evidence integrity mismatch")
            cursor = self.db.execute("""
                UPDATE simulation_run SET evidence = ?
                WHERE id = ? AND (evidence IS NULL OR evidence = ?)
                AND (SELECT COUNT(*) FROM simulation_fill WHERE run_id = ?) = ?
            """, (evidence, self.run_id, evidence, self.run_id, len(self.transitions)))
            if cursor.rowcount != 1:
                raise ValueError("final ledger reconciliation failed")


def replay(database: Path, strategy: str, *, kill_switch: bool = False) -> str:
    require_environment()
    if strategy not in {"S0", "S1", "S2"}:
        raise ValueError("expected S0, S1 or S2")
    raw = FIXTURE.read_bytes()
    structures = {tf: MarketStructure(tf, order_blocks=True) for tf in TIMEFRAMES}
    features, bars = [], []

    def observe(bar):
        if bar.minutes == 1:
            bars.append(asdict(bar))
        features.extend(asdict(event) for event in structures[bar.minutes].add(bar))

    with closing(sqlite3.connect(database)) as db:
        ledger = Ledger(db, {"schema": 3, "fixture": checksum(raw), "engine": PIN,
                             "strategy": strategy, "kill_switch": kill_switch})
        result = run(strategy, raw=raw, kill_switch=kill_switch,
                     on_fill=ledger.record, on_closed_bar=observe)
        ledger.complete(result, features, bars)
        return ledger.run_id
