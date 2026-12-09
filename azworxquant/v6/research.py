"""Archive deterministic, synthetic Nautilus replay evidence in a local SQLite file."""
import argparse
from contextlib import closing
from dataclasses import asdict
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import sys

from azworxquant.v6.backtest import run
from azworxquant.v6.candles import ClosedBar, TIMEFRAMES
from azworxquant.v6.structure import MarketStructure


def replay(database: Path, strategy: str, *, kill_switch: bool = False) -> str:
    """Commit one completed replay atomically, deduplicated by its canonical digest."""
    structures = {minutes: MarketStructure(minutes) for minutes in TIMEFRAMES}
    features = []

    def observe(bar: ClosedBar) -> None:
        features.extend(asdict(event) for event in structures[bar.minutes].add(bar))

    result = run(strategy, kill_switch=kill_switch, on_closed_bar=observe)
    evidence = json.dumps(
        {"schema": 1, "kill_switch": kill_switch, "replay": result, "structure": features},
        default=str, sort_keys=True, separators=(",", ":"),
    )
    digest = sha256(evidence.encode()).hexdigest()
    with closing(sqlite3.connect(database)) as db, db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS replay_evidence (
                digest TEXT PRIMARY KEY NOT NULL,
                evidence TEXT NOT NULL
            )
        """)
        db.execute("""
            INSERT INTO replay_evidence (digest, evidence) VALUES (?, ?)
            ON CONFLICT(digest) DO NOTHING
        """, (digest, evidence))
        stored = db.execute(
            "SELECT evidence FROM replay_evidence WHERE digest = ?", (digest,),
        ).fetchone()
        if stored != (evidence,):
            raise ValueError("stored replay evidence does not match its digest")
    return digest


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("--strategy", choices=("S0", "S1"), default="S1")
    parser.add_argument("--kill-switch", action="store_true")
    args = parser.parse_args()

    def offline(event, _args):
        if event in {"socket.connect", "socket.getaddrinfo"}:
            raise RuntimeError("network forbidden during fixture research replay")

    sys.addaudithook(offline)
    print(replay(args.database, args.strategy, kill_switch=args.kill_switch))


if __name__ == "__main__":
    main()
