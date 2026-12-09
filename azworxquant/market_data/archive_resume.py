"""Resumable monthly acquisition; one transactional writer per local data root."""
from contextlib import contextmanager
import sqlite3
from pathlib import Path

from .core import ARCHIVE, GateBlocked, QualityError, StorageError, reconcile
from .providers import month_bounds, require_access


class ArchiveJournal:
    def __init__(self, raw, provider):
        self.raw, self.provider = raw, provider
        self.origin = "fixture" if provider.fixture else "public"
        if self.origin == "public":
            require_access()
        self.path = Path(raw.root) / "archive-progress.sqlite"
        with self.transaction() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS months (
                origin TEXT NOT NULL, month TEXT NOT NULL, receipt TEXT NOT NULL,
                PRIMARY KEY(origin, month))""")

    @contextmanager
    def transaction(self):
        db = None
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            db = sqlite3.connect(self.path, timeout=90, isolation_level=None)
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE")
            yield db
            db.execute("COMMIT")
        except sqlite3.Error as exc:
            raise StorageError("Archive journal unavailable") from exc
        finally:
            if db is not None:
                db.close()

    def validate(self, key, month):
        receipt = self.raw.read(key)
        if (receipt.endpoint != ARCHIVE or receipt.origin != self.origin
                or receipt.request.get("month") != month):
            raise QualityError("Archive checkpoint source/month mismatch")
        return reconcile(self.raw, [key], *month_bounds(month))

    def collect(self, month):
        """Reuse a verified committed receipt; uncommitted raw files are orphans."""
        if self.origin == "public":
            require_access()
        month_bounds(month)
        with self.transaction() as db:
            row = db.execute("SELECT receipt FROM months WHERE origin=? AND month=?",
                             (self.origin,month)).fetchone()
            if row:
                self.validate(row[0],month)
                return row[0]
            key = self.provider.collect_month(month)
            self.validate(key,month)
            db.execute("INSERT INTO months VALUES(?,?,?)",(self.origin,month,key))
            return key
