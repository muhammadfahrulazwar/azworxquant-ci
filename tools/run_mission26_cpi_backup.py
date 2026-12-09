"""Create a consistent portable copy of public CPI capture and reservation state."""
import argparse
from contextlib import closing
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3

from azworxquant.market_data.core import checksum
from azworxquant.v6.macro_bls import MAX_DATABASE, public_snapshot
from azworxquant.v6.terminal_jobs import controlled_root, safe_file


def backup(source, target):
    source = safe_file(controlled_root(source.parent), source.name, limit=MAX_DATABASE)
    target = controlled_root(target.parent) / target.name
    if source == target:
        raise ValueError("choose a different output path")
    if any(target.with_name(target.name + suffix).exists() or target.with_name(target.name + suffix).is_symlink()
           for suffix in ("-journal", "-wal", "-shm")):
        raise ValueError("target has SQLite sidecars")
    # Exclusive creation preserves any existing operator workspace.
    with target.open("xb"):
        pass
    try:
        with closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)) as db, closing(sqlite3.connect(target)) as saved:
            db.execute("PRAGMA trusted_schema=OFF")
            db.backup(saved)
            if saved.execute("PRAGMA quick_check").fetchone() != ("ok",):
                raise ValueError("invalid SQLite backup")
        snapshot = public_snapshot(target, datetime.now(timezone.utc))
        return {"sha256": checksum(target.read_bytes()), "bytes": target.stat().st_size,
                "observations": len(snapshot["history"])}
    except Exception:
        target.unlink()
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(backup(args.source.absolute(), args.output.absolute()), indent=2))


if __name__ == "__main__":
    main()
