from contextlib import closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from hashlib import sha256
from importlib.util import find_spec
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from azworxquant.v6.candles import ClosedBar
from azworxquant.v6.research import replay
from azworxquant.v6.structure import MarketStructure

START = datetime(2026, 1, 1, tzinfo=timezone.utc)


def collect(rows):
    structure = MarketStructure(1)
    events = []
    for minute, op, high, low, close in rows:
        start = START + timedelta(minutes=minute)
        end = start + timedelta(minutes=1)
        events.extend(structure.add(ClosedBar(
            1, start, end, end + timedelta(seconds=2),
            *map(Decimal, (op, high, low, close)), 1, "fixture",
        )))
    return events


class MarketStructureTests(unittest.TestCase):
    def test_confirmation_and_prefix_invariance(self):
        rows = [(0, 10, 11, 9, 10), (1, 10, 14, 8, 13), (2, 12, 13, 10, 11),
                (3, 12, 15, 11, 13), (4, 13, 16, 12, 15), (5, 10, 11, 6, 7)]
        events = collect(rows)
        self.assertEqual(
            [(e.kind, e.direction) for e in events],
            [("pivot", "up"), ("pivot", "down"), ("sweep", "up"),
             ("bos", "up"), ("choch", "down"), ("pivot", "up")],
        )
        self.assertEqual(events[0].origin, START + timedelta(minutes=1))
        for length in range(len(rows) + 1):
            cutoff = START + timedelta(minutes=length, seconds=2)
            self.assertEqual(collect(rows[:length]), [e for e in events if e.available_at <= cutoff])

    def test_gap_publishes_only_after_third_close_and_does_not_span_missing_bar(self):
        rows = [(0, 9, 10, 8, 10), (1, 10, 13, 10, 12), (2, 12, 14, 11, 13)]
        self.assertEqual(collect(rows[:2]), [])
        event, = collect(rows)
        self.assertEqual((event.kind, event.lower, event.upper), ("fvg", 10, 11))
        self.assertEqual(collect(rows[:2] + [(3, *rows[2][1:])]), [])


class ResearchReplayTests(unittest.TestCase):
    def test_reopen_deduplicate_and_keep_risk_denial(self):
        if not find_spec("nautilus_trader"):
            if os.getenv("AQ_REQUIRE_V6_ENGINE") == "1":
                self.fail("engine is required")
            self.skipTest("optional engine unavailable")
        with TemporaryDirectory() as tmp:
            database = Path(tmp) / "replay.sqlite"
            digest = replay(database, "S1")
            self.assertEqual(replay(database, "S1"), digest)
            denied = replay(database, "S1", kill_switch=True)
            self.assertNotEqual(denied, digest)
            with closing(sqlite3.connect(database)) as db:
                rows = dict(db.execute("SELECT digest, evidence FROM replay_evidence"))
            self.assertEqual(len(rows), 2)
            for key, value in rows.items():
                self.assertEqual(sha256(value.encode()).hexdigest(), key)
            result = json.loads(rows[digest])
            self.assertTrue(result["replay"]["synthetic"])
            self.assertEqual(result["replay"]["cash_usd"], "9999.86")
            self.assertEqual(len(result["replay"]["fills"]), 2)
            self.assertIn("pivot", {e["kind"] for e in result["structure"]})
            denied_run = json.loads(rows[denied])["replay"]
            self.assertEqual(denied_run["fills"], [])
            self.assertTrue(denied_run["risk_halted"])
            self.assertTrue(any(o.get("denial") == "risk_halted" for o in denied_run["orders"]))
