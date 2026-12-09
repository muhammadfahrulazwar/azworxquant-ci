"""Mission 17 fixed-point, analytical parity and browser regressions."""

from contextlib import closing
from dataclasses import replace
from datetime import timedelta, timezone
from decimal import Decimal
from importlib.metadata import PackageNotFoundError
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from azworxquant.contracts import canonical_json
from azworxquant.market_data.core import GateBlocked, StorageError, checksum
from azworxquant.v6.admission import require_research_source
from azworxquant.v6.analytical_store import (
    _restricted_db, build_dataset, evidence_summary, forecast_baseline, research_queries, verify_logical,
)
from azworxquant.v6.analytical_ticks import (
    MINUTE_US, START_US, TIMEFRAMES, clock, close_groups, fixture_bars, generated_batches, logical_hash,
    polars, price_units, project, reference_groups, validate_batch,
)
from azworxquant.v6.candles import CandleAggregator
from azworxquant.v6.ledger import read_completed
from azworxquant.v6.quotes import QuoteTick, parse_fixture
from azworxquant.v6.runtime import DEFAULT_FIXTURE, _run_reference_slice, build_fixture_ledger
from azworxquant.v6.structure import MarketStructure
from tools.run_mission17_lab import dashboard, read_benchmark, run_benchmarks


class TickSchemaTests(unittest.TestCase):
    def test_six_decimal_values_and_limits(self):
        self.assertEqual(price_units(Decimal("1900.000001")), 1900000001)
        for value in (1900.0, "1900.000001", Decimal("NaN"), Decimal("Infinity"),
                      Decimal("1900.0000001"), Decimal("-1"), Decimal(0)):
            with self.subTest(value=value), self.assertRaises(ValueError):
                price_units(value)

    def test_invalid_ticks_and_equal_timestamp_ordinals(self):
        start = START_US
        raw = [(start + 4, 1, 10, 11), (start, 2, 10, 11), (start, 3, 10, 11),
               (start, 4, 12, 11), (start - 1, 5, 10, 11), (start + 60, 6, 10, 11),
               (start + 1, 7, 0, 11)]
        expected = [raw[1], raw[2], raw[0]]
        self.assertEqual(validate_batch(raw, start, start + 60, "reference"), expected)
        with self.assertRaises(ValueError):
            validate_batch([(start, 1, 10.0, 11)], start, start + 60, "reference")
        with self.assertRaises(ValueError):
            validate_batch([(start, 2, 10, 11)], start, start + 60, "reference")

    def test_historical_and_non_utc_are_rejected(self):
        quote = QuoteTick(clock(START_US), Decimal("1900.000001"), Decimal("1900.000002"),
                          1, "a" * 64, source="authorized-historical")
        with self.assertRaises(ValueError):
            project(quote)
        with self.assertRaises(ValueError):
            project(replace(quote, source="synthetic-fixture",
                            event_utc=quote.event_utc.astimezone(timezone(timedelta(hours=7)))))
        with self.assertRaisesRegex(ValueError, "unresolved"):
            require_research_source("authorized-historical")

    def test_reference_available_without_optional_dependencies(self):
        with patch("azworxquant.v6.analytical_ticks.version", side_effect=PackageNotFoundError):
            with self.assertRaises(GateBlocked):
                polars()
            raw = next(generated_batches(10))
            self.assertEqual(len(validate_batch(raw, START_US, START_US + MINUTE_US, "reference")), 10)

    def test_deterministic_generator_logical_rows(self):
        self.assertEqual(logical_hash(generated_batches(10_000)), logical_hash(generated_batches(10_000)))


class OptionalAnalytics(unittest.TestCase):
    def setUp(self):
        try:
            polars()
            with _restricted_db():
                pass
        except GateBlocked:
            if os.environ.get("AQ_REQUIRE_ANALYTICS") == "1":
                raise
            self.skipTest("hash-pinned analytical dependencies unavailable")

    def test_validation_polars_matches_rejected_and_out_of_order_rows(self):
        origin = START_US
        raw = [(origin+2, 1, 12345671, 12345672), (origin, 2, 12345673, 12345674),
               (origin, 3, 12345673, 12345674), (origin, 4, -1, 1), (origin, 5, 9, 8),
               (origin+10, 6, 2, 2)]
        expected = validate_batch(raw, origin, origin+10, "reference")
        self.assertEqual(validate_batch(raw, origin, origin+10, "polars"), expected)
        self.assertEqual([r[1] for r in expected], [2, 3, 1])

    def test_parquet_immutable_round_trip_and_partition_parity(self):
        with tempfile.TemporaryDirectory() as tmp:
            key, manifest, _ = build_dataset(tmp, 145_000)
            repeat, _, _ = build_dataset(tmp, 145_000, validation="polars")
            self.assertEqual(key, repeat)
            self.assertEqual(manifest, verify_logical(tmp, key))
            self.assertGreater(manifest["quality"]["exact_duplicates"], 0)
            self.assertGreater(manifest["quality"]["source_reversals"], 0)
            self.assertGreater(len(manifest["parquet"]["parts"]), 1)
            outputs = []
            for backend in ("reference", "polars", "duckdb"):
                with research_queries(tmp, key, backend) as (_, query):
                    development, holdout = query("development"), query("holdout")
                    self.assertLess(development["count_time_spread"][2], holdout["count_time_spread"][1])
                    with self.assertRaises(ValueError):
                        query("all")
                    with self.assertRaises(ValueError):
                        query("development", "select")
                    outputs.append((development, holdout))
            self.assertEqual(outputs[0], outputs[1])
            self.assertEqual(outputs[0], outputs[2])
            historical = canonical_json({**manifest, "kind": "authorized-historical"})
            forbidden = checksum(historical)
            (Path(tmp) / "manifests" / (forbidden + ".json")).write_bytes(historical)
            with self.assertRaisesRegex(StorageError, "scope"):
                verify_logical(tmp, forbidden)
            artifact = Path(tmp) / "objects" / (manifest["parquet"]["parts"][0]["sha256"] + ".parquet")
            artifact.write_bytes(b"tampered")
            with self.assertRaisesRegex(StorageError, "checksum"):
                verify_logical(tmp, key)
            with self.assertRaisesRegex(StorageError, "collision"):
                build_dataset(tmp, 145_000)

    def test_duckdb_native_lock_blocks_remote_and_unapproved_local_paths(self):
        with tempfile.TemporaryDirectory() as tmp, _restricted_db() as db:
            outside = Path(tmp) / "unapproved.csv"
            outside.write_text("a\n1\n")
            with self.assertRaisesRegex(Exception, "file system operations are disabled"):
                db.execute("SELECT * FROM read_csv(?)", [str(outside)])
            with self.assertRaisesRegex(Exception, "file system operations are disabled"):
                db.execute("SELECT * FROM read_parquet(?)", ["https://example.invalid/not-requested.parquet"])
            with self.assertRaisesRegex(Exception, "locked"):
                db.execute("SET enable_external_access = true")
            settings = db.execute("""SELECT current_setting('autoinstall_known_extensions'),
                                      current_setting('autoload_known_extensions')""").fetchone()
            self.assertEqual(settings, (False, False))

    def test_causal_gap_and_fixture_bars_match_existing_aggregator(self):
        rows = [QuoteTick(clock(START_US + offset), Decimal(price), Decimal(price) + Decimal("0.01"),
                          index+1, "b" * 64) for index, (offset, price) in enumerate((
            (0, "1900.01"), (0, "1900.02"), (10, "1900.03"), (3*MINUTE_US+9, "1900.04"),
            (4*MINUTE_US, "1900.05"), (6*MINUTE_US, "1900.07"), (16*MINUTE_US+3, "1900.08"),
        ))]
        agg = CandleAggregator()
        all_expected = [b for q in rows for b in agg.add(q)]
        expected = [b for b in all_expected if b.minutes == 1]
        projected = [project(q) for q in rows]
        for minutes in TIMEFRAMES:
            compact = list(close_groups(reference_groups(projected, minutes*MINUTE_US), minutes))
            oracle = [b for b in all_expected if b.minutes == minutes]
            self.assertEqual([(clock(row[0]), clock(row[2]), row[3:]) for row in compact], [
                (bar.start, bar.available_at,
                 (*map(price_units, (bar.open, bar.high, bar.low, bar.close)), bar.ticks))
                for bar in oracle
            ])
        self.assertEqual(expected[0].available_at, rows[3].event_utc)
        self.assertEqual(expected[0].close, Decimal("1900.03"))
        self.assertEqual(len(expected), 4)
        for backend in ("polars", "duckdb"):
            self.assertEqual(expected, fixture_bars(rows, backend))

    def test_runtime_and_all_three_reference_strategies_preserve_semantics(self):
        fixture = parse_fixture(DEFAULT_FIXTURE.read_bytes())
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ledgers = {}
            for backend in ("reference", "polars", "duckdb"):
                path = root / f"{backend}.sqlite"
                result = build_fixture_ledger(path, engine_mode="stdlib-reference", analytical_backend=backend)
                with closing(sqlite3.connect(path)) as db:
                    ledgers[backend] = {k: read_completed(db, v) for k, v in result["runs"].items()}
            self.assertEqual(ledgers["reference"], ledgers["polars"])
            self.assertEqual(ledgers["reference"], ledgers["duckdb"])
        agg = CandleAggregator()
        ref_bars = [b for q in fixture for b in agg.add(q) if b.minutes == 1]

        def downstream(bars, strategy):
            structure = MarketStructure(1, order_blocks=True)
            events = [e for bar in bars for e in structure.add(bar)]
            return _run_reference_slice(fixture, events, strategy, engine_mode="stdlib-reference")

        for strategy in ("S0", "S1", "S2"):
            expected = downstream(ref_bars, strategy)
            for backend in ("polars", "duckdb"):
                self.assertEqual(expected, downstream(fixture_bars(fixture, backend), strategy))

    def test_sealed_development_evidence_and_forecast_bridge(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data = root / "data"
            key, _, _ = build_dataset(data, 100_000)
            journal = root / "forecast.sqlite"
            report = forecast_baseline(data, key, journal, "duckdb")
            self.assertGreater(report["forecasts"], 0)
            self.assertEqual(report, forecast_baseline(data, key, journal, "polars"))
            runs = build_fixture_ledger(root / "sim.sqlite", engine_mode="stdlib-reference")["runs"]
            self.assertGreater(evidence_summary(root / "sim.sqlite", runs["S1:window-a:dev"])["closed_bars"], 0)
            with self.assertRaisesRegex(ValueError, "development"):
                evidence_summary(root / "sim.sqlite", runs["S1:window-a:holdout"])


class AnalyticsBrowserTests(unittest.TestCase):
    def test_actual_benchmark_dashboard(self):
        bundle, license_file = (os.environ.get(key) for key in ("AQ_LIGHTWEIGHT_BUNDLE", "AQ_LIGHTWEIGHT_LICENSE"))
        if not bundle or not license_file:
            if os.environ.get("AQ_REQUIRE_BROWSER") == "1":
                self.fail("verified chart bundle and license required")
            self.skipTest("verified chart bundle and license required")
        try:
            polars()
            with _restricted_db():
                pass
        except GateBlocked:
            if os.environ.get("AQ_REQUIRE_ANALYTICS") == "1":
                raise
            self.skipTest("optional analytical dependencies unavailable")
        from playwright.sync_api import sync_playwright
        from tests.v6_browser_fixture import generated_page

        with tempfile.TemporaryDirectory() as tmp, sync_playwright() as playwright:
            root = Path(tmp)
            identifier, report = run_benchmarks(root, (10_000,), repeats=2)
            report_path = root / f"benchmark-{identifier}.json"
            self.assertEqual(read_benchmark(report_path), report)
            output = root / "lab.html"
            dashboard(report_path, output, Path(bundle), Path(license_file))
            with playwright.chromium.launch(**({"channel": os.environ["AQ_PLAYWRIGHT_CHANNEL"]} if os.environ.get("AQ_PLAYWRIGHT_CHANNEL") else {})) as browser:
                page = browser.new_page(viewport={"width": 1440, "height": 900})
                errors = []
                page.on("pageerror", lambda error: errors.append(str(error)))
                with generated_page(output) as url:
                    page.goto(url)
                page.locator("html[data-ready=true]").wait_for(state="attached")
                self.assertTrue(page.locator("#data-engine-lab").is_visible())
                self.assertEqual(page.locator("#data-engine-results tr").count(), 3)
                self.assertEqual(page.locator("#operator-gates tr").count(), 3)
                self.assertIn("Setara", page.locator("#data-engine-results").inner_text())
                page.locator("#data-engine-metric").select_option("peak_rss_bytes")
                self.assertEqual(errors, [])
