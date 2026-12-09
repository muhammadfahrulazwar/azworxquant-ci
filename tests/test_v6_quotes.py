from datetime import timezone
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
import unittest

from azworxquant.v6.quotes import SPEC, fixture_ns, parse_fixture

RAW = (Path(__file__).resolve().parents[1] / "fixtures/synthetic_xauusd_ticks.csv").read_bytes()


class QuoteBoundaryTests(unittest.TestCase):
    def test_utc_and_milliseconds(self):
        a, b, *_ = parse_fixture(RAW)
        self.assertEqual(a.event_utc.isoformat(), "2026-01-05T14:00:00+00:00")
        self.assertEqual(a.event_utc.tzinfo, timezone.utc)
        self.assertEqual(fixture_ns(b) - fixture_ns(a), 100_000_000)

    def test_provenance_repeat(self):
        ticks = parse_fixture(RAW)
        self.assertEqual(ticks, parse_fixture(RAW))
        self.assertEqual(len(ticks), 5)
        self.assertTrue(all(t.source_sha256 == sha256(RAW).hexdigest() for t in ticks))
        self.assertTrue(all(t.source == "synthetic-fixture" for t in ticks))

    def test_spread_and_spec(self):
        a = parse_fixture(RAW)[0]
        self.assertEqual(a.spread, Decimal("0.20"))
        self.assertEqual(a.instrument_id, SPEC.instrument_id)
        self.assertEqual(SPEC.multiplier, Decimal(1))

    def test_equal_timestamp_identity(self):
        row = RAW.splitlines()[0]
        a, b = parse_fixture(row + b"\n" + row)
        self.assertEqual(a.event_utc, b.event_utc)
        self.assertNotEqual(a.sequence, b.sequence)

    def test_invalid_rows(self):
        for row in (b"", b"20260105 090000000,2.00,1.00,0", b"20260105 090000000,0.00,1.00,0", b"20260105 090000000,1.001,2.00,0", b"20260105 090000000,NaN,2.00,0", b"20260105 090000000,1.00,2.00,10", b"20260105 09000000,1.00,2.00,0"):
            with self.subTest(row=row), self.assertRaises(ValueError):
                parse_fixture(row)

    def test_time_reversal_rejected(self):
        with self.assertRaises(ValueError):
            parse_fixture(b"\n".join(reversed(RAW.splitlines())))

    def test_weekend_gap_not_filled(self):
        a, b = parse_fixture(b"20260109 120000000,1.00,1.01,0\n20260112 120000000,2.00,2.01,0")
        self.assertEqual((b.event_utc - a.event_utc).days, 3)

    def test_fixed_est_summer(self):
        a, = parse_fixture(b"20260701 090000000,1.00,1.01,0")
        self.assertEqual(a.event_utc.hour, 14)
