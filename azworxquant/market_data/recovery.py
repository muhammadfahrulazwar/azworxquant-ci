"""Durable fixture stream recovery; SQLite serializes generations and permits."""
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path
import sqlite3
from uuid import uuid4

from ..contracts import parse_utc, utc_text
from .checkpoint import restore
from .core import GateBlocked, QualityError, StorageError, HOUR, reconcile, utc

TTL = timedelta(seconds=30)


class RecoveryJournal:
    """One local fixture stream per data root. New generation fences prior trackers.

    A committed checkpoint is the watermark; active/issued permits are never
    restored into a new tracker. Database is local, not an authorization boundary.
    """
    def __init__(self, store, fixture=True):
        if not fixture:
            raise GateBlocked("Real stream recovery disabled")
        self.store = store
        self.path = Path(store.root) / "stream-recovery.sqlite"
        with self.transaction() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS recovery (
                singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                checkpoint TEXT NOT NULL, observed TEXT NOT NULL,
                generation TEXT NOT NULL, state TEXT NOT NULL
                CHECK(state IN ('issued','active','invalid')))""")

    @contextmanager
    def transaction(self):
        db = None
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            db = sqlite3.connect(self.path, timeout=5, isolation_level=None)
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE")
            yield db
            db.execute("COMMIT")
        except sqlite3.Error as exc:
            raise StorageError("Recovery journal transaction failed") from exc
        finally:
            if db is not None:
                db.close()  # rollback unfinished transaction, including injected exceptions

    def verified(self, checkpoint):
        start, end, keys = restore(self.store, checkpoint)
        if any(self.store.read(k).origin != "fixture" for k in keys):
            raise QualityError("Recovery origin mismatch")
        rows = reconcile(self.store, keys, start, end)
        if not rows:
            raise QualityError("Empty checkpoint")
        return start, end, keys, rows

    def issue(self, checkpoint, now):
        now = utc(now)
        start, end, keys, rows = self.verified(checkpoint)
        if end != now.replace(minute=0, second=0, microsecond=0):
            raise QualityError("Recovery must cover current closed cutoff")
        if any(row.bar.received_at > now for row in rows):
            raise QualityError("Future recovery receipt")
        with self.transaction() as db:
            prev = db.execute("SELECT checkpoint, observed FROM recovery WHERE singleton=1").fetchone()
            if prev:
                old_start, old_end, old_keys, prior = self.verified(prev[0])
                if now < parse_utc(prev[1]) or end < old_end or start > old_end-HOUR:
                    raise QualityError("Recovery clock/coverage regression")
                previous = {x.bar.key:x.bar.event_id for x in prior}
                overlap = [x for x in rows if x.bar.key in previous]
                if not overlap or any(previous[x.bar.key] != x.bar.event_id for x in overlap):
                    self.store.quarantine("Recovery overlap conflict", (*old_keys, *keys))
                    raise QualityError("Conflicting historical overlap")
            generation = uuid4().hex
            db.execute("INSERT OR REPLACE INTO recovery VALUES(1,?,?,?,'issued')",
                       (checkpoint, utc_text(now), generation))
        return generation

    def consume(self, generation, now):
        now = utc(now)
        with self.transaction() as db:
            row = db.execute("SELECT checkpoint, observed, generation, state FROM recovery WHERE singleton=1").fetchone()
            if row is None or row[2:] != (generation, "issued"):
                raise QualityError("Recovery permit invalid or already used")
            issued = parse_utc(row[1])
            if not issued <= now < issued+TTL or now.replace(minute=0, second=0, microsecond=0) != issued.replace(minute=0, second=0, microsecond=0):
                raise QualityError("Recovery permit expired or clock regressed")
            # Reverify immutable objects, including tamper after issuance.
            self.verified(row[0])
            db.execute("UPDATE recovery SET state='active', observed=? WHERE singleton=1", (utc_text(now),))

    def observe(self, generation, now):
        now = utc(now)
        with self.transaction() as db:
            row = db.execute("SELECT observed, generation, state FROM recovery WHERE singleton=1").fetchone()
            if row is None or row[1:] != (generation, "active") or now < parse_utc(row[0]):
                raise QualityError("Stream generation lost or clock regressed")
            db.execute("UPDATE recovery SET observed=? WHERE singleton=1", (utc_text(now),))

    def invalidate(self, generation):
        if generation is None:
            return
        with self.transaction() as db:
            db.execute("UPDATE recovery SET state='invalid' WHERE singleton=1 AND generation=?", (generation,))
