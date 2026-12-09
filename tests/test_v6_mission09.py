"""Tests for V6.1 Mission 09 & 09B — Functional AI Research Runtime & Browser Verification."""

from contextlib import closing, nullcontext
import importlib
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from azworxquant.market_data.core import checksum
import azworxquant.v6.dashboard as dash
from azworxquant.v6.learning import (
    run_structured_council,
    validate_council_opinion,
    verified_council_runs,
    verified_lessons,
)
from azworxquant.v6.runtime import build_fixture_ledger, run_research_pipeline
from tests.test_v6_mission08 import _sample_record


class TestMission09Runtime(unittest.TestCase):
    def test_prevents_self_retrieval_and_verifies_council_and_lesson_integrity(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            mem = Path(tmp) / "memory.sqlite"
            exp_id, rec = _sample_record(strategy="S2", status="unvalidated", dataset="a" * 64)

            first = run_structured_council(mem, exp_id, rec, created_utc="2026-12-07T12:00:00Z")
            self.assertEqual(first["prior_episode_ids"], [])

            second = run_structured_council(mem, exp_id, rec, created_utc="2026-12-07T12:05:00Z")
            self.assertEqual(first["council_run_id"], second["council_run_id"])
            self.assertEqual(second["prior_episode_ids"], [])

            runs = verified_council_runs(mem)
            self.assertEqual(len(runs), 1)
            self.assertEqual(runs[0]["council_run_id"], first["council_run_id"])
            self.assertEqual(len(verified_lessons(mem)), 1)

            with closing(sqlite3.connect(mem)) as db, db:
                db.execute("UPDATE council_runs SET provider = 'tampered' WHERE experiment_id = ?", (exp_id,))
            with self.assertRaises(ValueError):
                verified_council_runs(mem)

            with closing(sqlite3.connect(mem)) as db, db:
                db.execute("UPDATE lessons SET occurrence_count = 99")
            with self.assertRaises(ValueError):
                verified_lessons(mem)

    def test_rejects_mutable_risk_limit_opinion(self) -> None:
        with self.assertRaises(ValueError):
            validate_council_opinion({
                "role": "RiskReviewer",
                "provider": "mock",
                "summary": "bad",
                "prior_episode_count": 0,
                "limits_mutable": True,
            })

    def test_requires_dev_observation_for_hypothesis_generation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ledger = root / "ledger.sqlite"
            seeded = build_fixture_ledger(ledger)
            runs = seeded["runs"]
            with self.assertRaisesRegex(ValueError, "observation_id"):
                run_research_pipeline(
                    ledger_path=ledger,
                    registry_path=root / "registry.sqlite",
                    memory_path=root / "memory.sqlite",
                    vault_dir=root / "vault",
                    cycles=[{"champion_id": runs["S0:window-a:holdout"], "challenger_id": runs["S1:window-a:holdout"]}],
                )

    def test_unified_fixture_pipeline_and_mandatory_browser_rendering(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ledger = root / "ledger.sqlite"
            dashboard_path = root / "dashboard.html"
            summary_path = root / "research_summary.md"
            seeded = build_fixture_ledger(ledger)
            self.assertGreater(seeded["ticks"], 100)
            self.assertGreater(seeded["bars"], 10)
            runs = seeded["runs"]

            cycles = [
                {"champion_id": runs["S0:window-a:holdout"], "challenger_id": runs["S1:window-a:holdout"], "observation_id": runs["S1:window-a:dev"]},
                {"champion_id": runs["S0:window-b:holdout"], "challenger_id": runs["S1:window-b:holdout"], "observation_id": runs["S1:window-b:dev"]},
            ]

            bundle_env = os.environ.get("AQ_LIGHTWEIGHT_BUNDLE")
            lic_env = os.environ.get("AQ_LIGHTWEIGHT_LICENSE")
            if bundle_env and lic_env:
                bundle = Path(bundle_env).read_bytes()
                lic = Path(lic_env).read_bytes()
                cm = nullcontext()
            else:
                bundle = b"window.LightweightCharts={createChart:()=>({addSeries:()=>({setData:()=>{}}),timeScale:()=>({fitContent:()=>{}})}),createSeriesMarkers:()=>({setMarkers:()=>{}}),CandlestickSeries:'c',LineSeries:'l'};"
                lic = b"Apache-2.0"
                cm = patch.multiple(dash, BUNDLE_SHA256=checksum(bundle), LICENSE_SHA256=checksum(lic))

            with cm:
                result = run_research_pipeline(
                    ledger_path=ledger,
                    registry_path=root / "registry.sqlite",
                    memory_path=root / "memory.sqlite",
                    vault_dir=root / "vault",
                    cycles=cycles,
                    summary_out=summary_path,
                    dashboard_out=dashboard_path,
                    bundle_bytes=bundle,
                    license_bytes=lic,
                )

            self.assertEqual(result["ai_readiness"]["local_llm_status"], "BLOCKED")
            self.assertEqual(result["cycles"][0]["prior_episodes_retrieved"], 0)
            self.assertEqual(result["cycles"][1]["prior_episodes_retrieved"], 1)
            self.assertEqual(result["verified_registry_count"], 2)
            self.assertEqual(result["verified_council_runs_count"], 2)
            self.assertTrue(summary_path.exists())
            self.assertTrue(dashboard_path.exists())
            html_text = dashboard_path.read_text(encoding="utf-8")
            self.assertIn("offline-rule-council-v2", html_text)
            self.assertIn("TERVERIFIKASI", html_text)

            require_browser = os.environ.get("AQ_REQUIRE_BROWSER") == "1"
            try:
                sync_playwright = importlib.import_module("playwright.sync_api").sync_playwright
            except ImportError:
                if require_browser:
                    raise
                self.skipTest("playwright not installed (set AQ_REQUIRE_BROWSER=1 to enforce)")

            with sync_playwright() as p:
                browser = None
                channel = os.environ.get("AQ_PLAYWRIGHT_CHANNEL")
                if require_browser:
                    options = ({"channel": channel} if channel else {},)
                else:
                    options = ({"channel": "msedge"}, {"channel": "chrome"}, {})
                for kwargs in options:
                    try:
                        browser = p.chromium.launch(**kwargs)
                        break
                    except Exception:
                        if require_browser:
                            raise
                        continue
                if browser is None:
                    if require_browser:
                        raise RuntimeError("No Playwright browser executable available")
                    self.skipTest("No Playwright browser executable available")
                page = browser.new_page()
                page.set_content(html_text)
                self.assertEqual(page.get_attribute("html", "data-ready"), "true")
                self.assertTrue(page.locator("#intelligence").is_visible())
                summary_text = page.locator("#learning-summary").text_content() or ""
                self.assertIn("offline-rule-council-v2", summary_text)
                self.assertIn("TERVERIFIKASI", summary_text)
                self.assertEqual(page.locator("#learning-episodes tr").count(), 2)
                self.assertEqual(page.locator("#learning-council tr").count(), 2)
                browser.close()


if __name__ == "__main__":
    unittest.main()
