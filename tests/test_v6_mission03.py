from contextlib import closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from importlib.metadata import PackageNotFoundError, version
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from azworxquant.market_data.core import checksum
from azworxquant.v6.candles import ClosedBar
from azworxquant.v6.ledger import Ledger, replay
from azworxquant.v6.rc10 import PIN, run
from azworxquant.v6.structure import MarketStructure
from azworxquant.v6.tick_import import validate


def has_rc10():
    try:
        return version("nautilus_trader") == PIN
    except PackageNotFoundError:
        return False


class FeatureTests(unittest.TestCase):
    def test_order_block_requires_break_and_is_prefix_invariant(self):
        source = [
            (10, 11, 9, 10), (10, 14, 8, 13), (12, 13, 10, 11),
            (12, 15, 11, 13), (13, 16, 12, 15),
        ]
        start = datetime(2026, 1, 5, tzinfo=timezone.utc)

        def collect(rows):
            detector = MarketStructure(1, order_blocks=True)
            events = []
            for i, prices in enumerate(rows):
                stamp = start + timedelta(minutes=i)
                end = stamp + timedelta(minutes=1)
                events.extend(detector.add(ClosedBar(
                    1, stamp, end, end, *map(Decimal, prices), 1, "fixture",
                )))
            return events

        full = collect(source)
        event, = [e for e in full if e.kind == "order_block"]
        self.assertEqual((event.direction, event.lower, event.upper), ("up", 10, 13))
        self.assertEqual(event.origin, start + timedelta(minutes=2))
        self.assertEqual(event.available_at, start + timedelta(minutes=5))
        for i in range(len(source) + 1):
            self.assertEqual(collect(source[:i]), [
                e for e in full if e.available_at <= start + timedelta(minutes=i)
            ])


class ImportTests(unittest.TestCase):
    def setUp(self):
        self.manifest = {
            "symbol": "XAU/USD", "provider": "TEST", "feed": "synthetic test feed",
            "instrument_spec_ref": "test-contract", "rights_ref": "synthetic-test",
            "approved_by": "test", "rights_scope": "local-research-and-retention",
            "session_start_utc": "2026-01-05T14:00:00Z",
            "session_end_utc": "2026-01-05T15:00:00Z", "price_precision": 2,
            "format": "histdata-est", "data_kind": "synthetic-vendor",
        }

    def validate(self, raw, **overrides):
        return validate(raw, {**self.manifest, "sha256": checksum(raw), **overrides})

    def test_histdata_fixed_est_and_utc_export(self):
        raw = b"20260105 090000000,2000.00,2000.20,0\n20260105 090000000,2000.01,2000.21,0\n"
        result = self.validate(raw)
        self.assertEqual(result["rows"], 2)
        self.assertEqual(result["first_utc"], "2026-01-05T14:00:00+00:00")
        result = self.validate(b"event_utc,bid,ask\n2026-01-05T14:00:00Z,2000.00,2000.20",
                               format="utc-csv")
        self.assertEqual(result["rows"], 1)

    def test_rejects_invalid_scope_digest_precision_session_and_order(self):
        valid = b"20260105 090000000,2000.00,2000.20,0"
        for override in ({"rights_ref": ""}, {"sha256": "wrong"}, {"price_precision": 3}):
            with self.subTest(override=override), self.assertRaises(ValueError):
                self.validate(valid, **override)
        for invalid in (b"20260105 100000000,2000.00,2000.20,0",
                        b"20260105 090000000,2000.20,2000.00,0",
                        b"20260105 090000001,2000.00,2000.20,0\n" + valid):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                self.validate(invalid)


class LedgerTests(unittest.TestCase):
    def test_invalid_transition_is_not_persisted(self):
        with closing(sqlite3.connect(":memory:")) as db:
            ledger = Ledger(db, {"schema": 1})
            with self.assertRaisesRegex(ValueError, "invalid fill"):
                ledger.record({"side": "BUY", "price": "2000", "fee": "0.25"}, Decimal(10000), False)
            self.assertEqual(db.execute("SELECT count(*) FROM simulation_fill").fetchone()[0], 0)


@unittest.skipUnless(has_rc10(), "isolated RC10 environment required")
class Rc10Tests(unittest.TestCase):
    def test_recover_after_durable_fill_and_detect_mismatch(self):
        def interrupt(strategy, **kwargs):
            checkpoint = kwargs["on_fill"]

            def save_then_interrupt(*args):
                checkpoint(*args)
                raise OSError("simulated interruption after committed fill")

            return run(strategy, **{**kwargs, "on_fill": save_then_interrupt})

        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "simulation.sqlite"
            with patch("azworxquant.v6.ledger.run", interrupt):
                with self.assertRaisesRegex(OSError, "simulated interruption"):
                    replay(path, "S2")
            with closing(sqlite3.connect(path)) as db:
                self.assertIsNone(db.execute("SELECT evidence FROM simulation_run").fetchone()[0])
                self.assertEqual(db.execute("SELECT count(*) FROM simulation_fill").fetchone()[0], 1)
            run_id = replay(path, "S2")
            self.assertEqual(replay(path, "S2"), run_id)
            with closing(sqlite3.connect(path)) as db, db:
                self.assertEqual(db.execute("SELECT count(*) FROM simulation_fill").fetchone()[0], 2)
                evidence = json.loads(db.execute("SELECT evidence FROM simulation_run").fetchone()[0])
                self.assertEqual(evidence["replay"]["cash_usd"], "9998.13")
                self.assertTrue(evidence["replay"]["flat"])
                self.assertTrue(any(event["kind"] == "bos" for event in evidence["structure"]))
                db.execute("UPDATE simulation_fill SET transition = '{}' WHERE ordinal = 1")
            with self.assertRaisesRegex(ValueError, "checkpoint reconciliation failed"):
                replay(path, "S2")

    def test_s2_risk_denial(self):
        result = run("S2", kill_switch=True)
        self.assertEqual(result["fills"], [])
        self.assertTrue(result["risk_halted"])
        self.assertEqual(result["orders"][0]["denial"], "risk_halted")

    def test_quote_observer_error_fails_closed(self):
        def fail(_bar):
            raise ValueError("observer failure")

        with self.assertRaisesRegex(ValueError, "observer failure"):
            run("S0", on_closed_bar=fail)
