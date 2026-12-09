"""Comparative scoring, portable CPI state and integrated benchmark views."""
from contextlib import closing
from copy import deepcopy
from datetime import timedelta
from importlib.util import find_spec
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from azworxquant.v6 import orchestrator, prospective_cpi, strategy_lab as lab
from azworxquant.v6.quantitative_benchmark import aligned_forecast_comparison, strategy_comparison
from azworxquant.v6.terminal_jobs import Jobs
from test_v6_mission18 import Client, live
from test_v6_mission22 import artifact, start
from test_v6_mission23 import fixture, offline_capture
from test_v6_mission25 import PERIOD, RELEASE
from tools.run_mission26_cpi_backup import backup


class QuantitativeTests(unittest.TestCase):
    def test_reproducible_comparison_and_fail_closed_mismatch(self):
        config = lab.configuration(lab.DEFAULT_CONFIG)
        evidence, _ = lab.build_experiment(config)
        batch = {"id": lab.digest(evidence["manifest"]), "evidence": evidence}
        comparison = strategy_comparison(batch)
        self.assertEqual(comparison, strategy_comparison(batch))
        self.assertEqual(orchestrator.numerical_evaluation(batch)["quantitative"], comparison)
        s3 = next(r for r in comparison["rankings"]["net_pnl_usd"] if r["strategy"] == "S3")
        self.assertLess(float(s3["extra_slippage_fixed_fills_usd"]), float(s3["net_pnl_usd"]))
        self.assertEqual(sum(r["frozen_folds"] for r in comparison["stability"]), 3)
        self.assertEqual(len(comparison["comparison"]), 28)
        invalid = deepcopy(batch)
        row = next(r for r in invalid["evidence"]["rows"] if r["spec"]["partition"] == "validation")
        row["outcome"]["assumptions"]["latency_ms"] += 1
        with self.assertRaisesRegex(ValueError, "assumptions"):
            strategy_comparison(invalid)
        invalid["evidence"]["folds"][0]["training_end"] = invalid["evidence"]["folds"][0]["validation_start"]
        with self.assertRaisesRegex(ValueError, "fold"):
            strategy_comparison(invalid)

    def test_forecast_models_share_exact_causal_origins(self):
        _, sessions = lab.fixture()
        market = orchestrator.prepare_market(sessions[0])
        chronos = os.getenv("AQ_M26_CHRONOS")
        result = aligned_forecast_comparison(market, Path(chronos) if chronos else None)
        sets = []
        for model in result["models"]:
            if model["status"] == "unavailable":
                continue
            self.assertEqual(model["coverage"], 1)
            self.assertEqual(len(model["rows"]), 57)
            sets.append([(row["origin"], row["resolved_at"], row["actual"]) for row in model["rows"]])
            self.assertTrue(all(row["origin"] < row["resolved_at"] <= market["available_at"]
                                for row in model["rows"]))
        self.assertTrue(all(reference == sets[0] for reference in sets))
        if chronos:
            model = result["models"][-1]
            self.assertEqual(model["nominal_interval_coverage"], 0.8)
            self.assertLess(model["scores"]["mae"], result["models"][0]["scores"]["mae"])

    def test_verified_memory_reuses_evidence_without_repeating_candidate(self):
        with TemporaryDirectory() as temp:
            jobs = Jobs(Path(temp) / "jobs")
            try:
                first, trace = start(jobs)
                _, second = start(jobs, memory_sessions=[first["id"]])
                self.assertTrue(artifact(trace, "reflection")["failure"])
                self.assertTrue(artifact(trace, "evaluation")["quantitative"]["rankings"])
                self.assertNotEqual(artifact(trace, "proposal")["parameters"], artifact(second, "proposal")["parameters"])
                self.assertEqual(artifact(second, "council")["reused_memory"][0]["source_session"], first["id"])
            finally:
                jobs.close()

    def test_consistent_cpi_copy_preserves_reservation_and_first_seen(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            original = root / "macro-bls.sqlite"
            portable = root / "portable.sqlite"
            offline_capture(original)
            body = json.loads(fixture())
            body["Results"]["series"][0]["data"].insert(0, {"year": "2026", "period": "M11", "value": "338.123"})
            clock = iter([RELEASE, RELEASE + timedelta(seconds=3)])
            recorded = prospective_cpi.poll(original, PERIOD, clock=lambda: next(clock),
                                             exchange=lambda _: json.dumps(body).encode())
            self.assertEqual(recorded["status"], "first_observed")
            backup(original, portable)
            for path in (original, portable):
                with closing(sqlite3.connect(path)) as db:
                    rows = db.execute("SELECT status FROM cpi_attempt_v1").fetchall()
                    self.assertEqual(rows, [("first_observed",)])
            restored = prospective_cpi.poll(portable, PERIOD, clock=lambda: RELEASE + timedelta(minutes=2),
                                            exchange=lambda _: self.fail("reissued a request"))
            self.assertEqual(restored["first_observed_at"], recorded["first_observed_at"])
            with self.assertRaises(FileExistsError):
                backup(original, portable)


class BrowserTests(unittest.TestCase):
    def test_benchmarks_in_existing_terminal_pages(self):
        bundle, license_path = os.getenv("AQ_LIGHTWEIGHT_BUNDLE"), os.getenv("AQ_LIGHTWEIGHT_LICENSE")
        if not (bundle and license_path and find_spec("playwright")):
            if os.getenv("AQ_REQUIRE_BROWSER") == "1":
                self.fail("mandatory browser assets unavailable")
            self.skipTest("browser assets unavailable")
        from playwright.sync_api import expect, sync_playwright

        with TemporaryDirectory() as temp, sync_playwright() as playwright:
            args = ["--bundle", bundle, "--license", license_path]
            if chronos := os.getenv("AQ_M26_CHRONOS"):
                args += ["--research-chronos", chronos]
            options = {"channel": os.environ["AQ_PLAYWRIGHT_CHANNEL"]} if os.getenv("AQ_PLAYWRIGHT_CHANNEL") else {}
            with live(Path(temp), args) as (origin, token), playwright.chromium.launch(**options) as browser:
                self.assertEqual(Client(origin).call("/forecasts/aligned-comparison")[0], 401)
                page = browser.new_page(viewport={"width": 1440, "height": 1000})
                page.goto(origin + "/#" + token)
                page.get_by_role("link", name="Strategy Research Lab", exact=True).click()
                page.get_by_role("button", name="Run synthetic batch").click()
                page.get_by_role("button", name="Load verified result").click(timeout=18000)
                expect(page.get_by_role("heading", name="Walk-forward strategy rankings")).to_be_visible()
                page.get_by_label("Ranking metric").select_option("drawdown_usd")
                expect(page.get_by_role("heading", name="Fixed-fill slippage sensitivity")).to_be_visible()
                self.capture(page, "strategy")
                page.get_by_role("link", name="Forecasting Lab", exact=True).click()
                expect(page.get_by_role("heading", name="Matched-origin CPU forecast comparison")).to_be_visible()
                expect(page.locator(".chart canvas").first).to_be_visible()
                self.capture(page, "forecast")

    def capture(self, page, tag):
        for name, width, height in (("desktop", 1440, 1000), ("mobile", 390, 844)):
            page.set_viewport_size({"width": width, "height": height})
            self.assertTrue(page.evaluate("document.documentElement.scrollWidth <= innerWidth"))
            if root := os.getenv("AQ_M26_SCREENSHOTS"):
                folder = Path(root)
                folder.mkdir(parents=True, exist_ok=True)
                page.screenshot(path=folder / f"{tag}-{name}.png", full_page=True)
        page.set_viewport_size({"width": 1440, "height": 1000})
