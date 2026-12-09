from dataclasses import replace
from decimal import Decimal, ROUND_HALF_EVEN
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from zipfile import ZipFile

from azworxquant.v6.assumptions import Assumptions
from azworxquant.v6.backtest import FIXTURE, _run
from azworxquant.v6.histdata_quality import inspect, parse
from azworxquant.v6.quotes import parse_fixture
from test_v6_mission03 import has_rc10


class NormalizationTests(unittest.TestCase):
    def test_order_ties_duplicates_gap_and_provenance(self):
        def row(clock, bid="2000.000001"):
            return f"20261102 {clock},{bid},2000.250001,0\n".encode()

        first = row("090000000")
        later = row("090001000")
        distinct = row("090000000", "2000.000002")
        # Include enough stable rows so that one late row remains within the policy.
        raw = first + later + distinct + later * 22
        raw += b"".join(row(f"09{minute:02}00000") for minute in range(1, 60))
        raw += row("120000000")
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "sample.zip"
            with ZipFile(source, "w") as archive:
                archive.writestr("ticks.csv", raw)
            hashes = {"zip_digest": sha256(source.read_bytes()).hexdigest(),
                      "csv_digest": sha256(raw).hexdigest()}
            result = inspect(source, root / "first", member="ticks.csv", **hashes)
            self.assertEqual(result, inspect(source, root / "second", member="ticks.csv", **hashes))
            self.assertEqual(result["late_rows"], 1)
            self.assertEqual(result["counts"]["exact_duplicate_rows"], 22)
            self.assertEqual(result["counts"]["distinct_quote_timestamp_groups"], 1)
            self.assertEqual(result["gaps"][0]["classification"], "unclassified")
            normalized = (root / "first/normalized.csv").read_bytes()
            self.assertTrue(normalized.startswith(first + distinct + later))
            self.assertEqual((root / "first/source-ordinals.txt").read_text().splitlines()[:3], ["1", "3", "2"])
            self.assertEqual(result["normalized"]["normalized_sha256"], sha256(normalized).hexdigest())
            with self.assertRaisesRegex(ValueError, "CSV checksum"):
                inspect(source, root / "bad", member="ticks.csv",
                        **dict(hashes, csv_digest="0" * 64))
            self.assertFalse((root / "bad").exists())

    def test_bad_row_and_crossed_quote(self):
        with self.assertRaisesRegex(ValueError, "malformed"):
            parse(b"bad row", 1)
        with self.assertRaisesRegex(ValueError, "crossed"):
            parse(b"20261102 090000000,2.000000,1.000000,0\n", 1)


@unittest.skipUnless(has_rc10(), "isolated RC10 environment required")
class PrecisionTests(unittest.TestCase):
    def test_six_decimal_fill_and_native_accounting(self):
        delta = Decimal(".000123")
        ticks = tuple(replace(quote, bid=quote.bid + delta, ask=quote.ask + delta)
                      for quote in parse_fixture(FIXTURE.read_bytes()))
        with self.assertRaisesRegex(ValueError, "exact USD cents"):
            Assumptions(price_precision=6)
        config = Assumptions(price_precision=6, settlement="native-exact")
        result = _run("S2", False, None, None, rc10=True, dataset=ticks, assumptions=config)
        denied = _run("S2", True, None, None, rc10=True, dataset=ticks, assumptions=config)
        self.assertEqual(denied["fills"], [])
        buy, sell = result["fills"]
        self.assertEqual((buy["price"], sell["price"]), ("2002.260124", "2000.910122"))
        self.assertEqual([fill["fee"] for fill in result["fills"]], ["0.25", "0.25"])
        self.assertEqual(result["orders"][-1]["reason"], "stop")
        self.assertEqual(result["cash_usd"], "9998.149998")
        cents = Decimal(".01")
        rounded = [Decimal(fill["price"]).quantize(cents, rounding=ROUND_HALF_EVEN)
                   for fill in result["fills"]]
        self.assertEqual(rounded[1] - rounded[0] - 2 * config.fee, Decimal("-1.85"))
        self.assertNotEqual(Decimal(result["net_pnl_usd"]), Decimal("-1.85"))
