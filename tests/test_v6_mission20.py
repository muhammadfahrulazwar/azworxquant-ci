"""Synthetic strategy lab contracts, chronology, storage and browser journey."""
from contextlib import closing
from dataclasses import replace
from datetime import datetime
from decimal import Decimal
from importlib.util import find_spec
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import sys
from time import perf_counter
import unittest
from unittest.mock import patch

from azworxquant.v6.candles import CandleAggregator
from azworxquant.v6.scalping import EmaCross, LATENCY
from azworxquant.v6.strategy_critique import critique, mock_proposal, review_context, verified_review
from azworxquant.v6.strategy_execution import replay_lab
from azworxquant.v6.strategy_features import FeatureStream, LabSignals, registry
from azworxquant.v6.strategy_lab import (DEFAULT_CONFIG, build_experiment, configuration, digest, execute,
                                        fixture, read_experiment, validate_fold)
from test_v6_mission18 import Client, live, poll


class StrategyCoreTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.config = configuration(DEFAULT_CONFIG)
        cls.recipe, cls.sessions = fixture()
        result, cls.telemetry = build_experiment(cls.config)
        cls.batch = {"id": digest(result["manifest"]), "evidence": result}

    def test_registry_and_grid_allowlist(self):
        strategies = registry()["strategies"]
        self.assertEqual([s["id"] for s in strategies], ["S0", "S1", "S2", "S3"])
        self.assertTrue(all(s["causal"] for s in strategies))
        self.assertEqual(self.config.run_count, 93)
        for fields in ({"lookbacks": [3, 3]}, {"lookbacks": [True]}, {"lookbacks": [12]},
                       {"dip_cents": [12, 20]}, {"max_runs": 92}, {"features": ["future_return"]},
                       {"wall_seconds": 60}, {"memory_mib": 2048}, {"concurrency": 2},
                       {"data_path": "private"}, {"short": True}):
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                configuration({**DEFAULT_CONFIG, **fields})

    def test_causal_features_and_missing_observations(self):
        ticks = self.sessions[0].ticks
        def rows(data):
            agg = CandleAggregator()
            stream = FeatureStream(3)
            return [stream.add(bar, q) for q in data for bar in agg.add(q) if bar.minutes == 1]
        baseline = rows(ticks)
        self.assertEqual(rows(ticks[:40]), baseline[:len(rows(ticks[:40]))])
        self.assertIsNone(baseline[0]["mean_distance"])
        self.assertIsNone(baseline[1]["mean_distance"])
        self.assertIsNotNone(baseline[2]["mean_distance"])
        gaps = rows(q for q in ticks if q.event_utc.minute not in (10, 11))
        self.assertIsNone(next(p for p in gaps if p["available_at"].minute == 12)["mean_distance"])
        aggregator = CandleAggregator()
        bar = next(bar for q in ticks for bar in aggregator.add(q) if bar.minutes == 1)
        with self.assertRaises(ValueError):
            FeatureStream(3).add(bar, ticks[0])

    def test_existing_cash_and_signal_equivalence(self):
        from azworxquant.v6.runtime import _run_reference_slice

        agg = CandleAggregator()
        ema = EmaCross()
        adapter = LabSignals("S1")
        for q in self.sessions[1].ticks:
            bars = agg.add(q)
            self.assertEqual(adapter.on_quote(bars, q)[0], ema.signal(bars))
        ticks = self.sessions[1].ticks
        previous = _run_reference_slice(ticks, [], "S0", engine_mode="stdlib-reference")[1]
        current, _ = replay_lab(ticks, "S0", {}, (), "base", perf_counter() + 3)
        self.assertEqual(Decimal(previous["metrics"]["net_pnl_usd"]), Decimal(current["metrics"]["net_pnl_usd"]))
        self.assertEqual(current["metrics"]["entries"], 0)
        for key in ("win_rate", "profit_factor", "average_gain_usd", "average_loss_usd"):
            self.assertIsNone(current["metrics"][key])

    def test_chronology_rejects_overlap_and_reserved_holdout(self):
        a, b, _, _ = self.sessions
        boundary = datetime.fromisoformat(self.recipe["sealed_holdout"]["start_utc"])
        validate_fold((a,), b, boundary)
        for train, evaluation in (((b,), a), ((a,), a), ((replace(a, ticks=(*a.ticks, b.ticks[0])),), b)):
            with self.assertRaisesRegex(ValueError, "contaminated"):
                validate_fold(train, evaluation, boundary)
        with self.assertRaises(ValueError):
            validate_fold((a,), b, b.start)
        evidence = self.batch["evidence"]
        self.assertEqual(evidence["holdout_runs"], 0)
        self.assertEqual([len(f["training_sessions"]) for f in evidence["folds"]], [1, 2, 3])
        for fold in evidence["folds"]:
            self.assertLess(fold["training_end"], fold["validation_start"])
            for row in evidence["rows"]:
                spec = row["spec"]
                if spec["fold"] == fold["fold"] and spec["partition"] == "validation" and spec["strategy"] == "S3":
                    self.assertEqual(spec["parameters"], fold["frozen_parameters"])

    def test_cost_latency_and_risk_scenarios(self):
        from azworxquant.v6.macro import utc

        rows = {(r["spec"]["scenario"], r["spec"]["strategy"]): r["outcome"] for r in self.batch["evidence"]["rows"]
                if r["spec"]["fold"] == 2 and r["spec"]["partition"] == "validation"}
        base = rows["base", "S3"]
        self.assertGreater(base["metrics"]["closed_trades"], 0)
        self.assertTrue(all(utc(f["utc"]) - utc(f["signal_utc"]) >= LATENCY for f in base["fills"]))
        latency = rows["latency", "S3"]
        self.assertEqual(latency["assumptions"]["latency_ms"], 1250)
        self.assertNotEqual(base["fills"], latency["fills"])
        self.assertGreater(sum(rows["wide-spread", "S3"]["metrics"]["risk_denials"].values()), 0)
        self.assertEqual(rows["risk-stop", "S3"]["metrics"]["entries"], 0)
        self.assertLess(rows["missing-quotes", "S3"]["metrics"]["quote_count"], base["metrics"]["quote_count"])
        self.assertGreater(Decimal(rows["high-fees", "S3"]["assumptions"]["fee_per_side_usd"]),
                           Decimal(base["assumptions"]["fee_per_side_usd"]))
        self.assertNotEqual(base["metrics"]["net_pnl_usd"], rows["adverse", "S3"]["metrics"]["net_pnl_usd"])

    def test_deadline_no_optional_dependencies(self):
        with self.assertRaises(TimeoutError):
            replay_lab(self.sessions[0].ticks, "S0", {}, (), "base", perf_counter() - 1)
        with patch("importlib.util.find_spec", side_effect=AssertionError("optional discovery")):
            replay_lab(self.sessions[0].ticks, "S3", {"lookback": 3, "dip_cents": 20}, (), "base",
                       perf_counter() + 3)

    def test_reproducible_sealed_sqlite_and_memory(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            database, memory = root / "experiments.sqlite", root / "memory.sqlite"
            first = execute(database, self.config)
            repeat = execute(database, self.config)
            self.assertEqual(first, repeat)
            self.assertEqual(first, self.batch["id"])
            result = critique(database, memory, first)
            self.assertEqual(result["roles_executed"], 7)
            self.assertEqual(critique(database, memory, first)["execution_mode"], "cached")
            with closing(sqlite3.connect(database)) as db:
                readback = read_experiment(db, first)
                check = verified_review(readback, memory)
                self.assertGreaterEqual(check["graph_links"], 4)
                self.assertEqual(check["failure"]["status"], "unvalidated")
                self.assertEqual(db.execute("SELECT count(*) FROM strategy_batches").fetchone()[0], 1)
                db.execute("UPDATE strategy_batches SET payload='{}'")
                with self.assertRaisesRegex(ValueError, "integrity"):
                    read_experiment(db, first)
            with closing(sqlite3.connect(memory)) as db, db:
                db.execute("UPDATE episodes SET payload='{}'")
            with self.assertRaises(ValueError):
                verified_review(readback, memory)

    def test_mock_proposal_schema_and_authorizations(self):
        record, summary = review_context(self.batch)
        self.assertEqual(mock_proposal(lambda body: body, self.batch), self.config)
        valid = record["propose"]["structured"]
        validation = next(r["id"] for r in self.batch["evidence"]["rows"] if r["spec"]["partition"] == "validation")
        self.assertNotIn(validation, summary["run_ids"])
        for contamination in ({"required_evidence": [validation]}, {"strategy": "short"},
                              {"configuration": {**DEFAULT_CONFIG, "memory_mib": 512}},
                              {"code": "not executable"}, {"configuration": {**DEFAULT_CONFIG, "holdout": True}}):
            with self.assertRaises(ValueError):
                mock_proposal(lambda _: json.dumps({**valid, **contamination}), self.batch)


class StrategyAPITests(unittest.TestCase):
    def test_authenticated_worker_and_legacy_routes(self):
        with tempfile.TemporaryDirectory() as tmp, live(Path(tmp)) as (origin, token):
            client = Client(origin)
            self.assertEqual(client.call("/strategy-lab")[0], 401)
            client.login(token)
            self.assertEqual(len(client.call("/strategy-lab")[1]["strategies"]), 4)
            self.assertEqual(client.call("/strategy-lab/jobs", DEFAULT_CONFIG,
                                         headers={"Origin": "https://unapproved.invalid"})[0], 403)
            self.assertEqual(client.call("/strategy-lab/jobs", {**DEFAULT_CONFIG, "max_runs": 4})[0], 409)
            self.assertEqual(client.call("/strategy-lab/jobs", {**DEFAULT_CONFIG, "path": "private"})[0], 422)
            status, request = client.call("/strategy-lab/jobs", DEFAULT_CONFIG)
            self.assertEqual(status, 202)
            job_id = request["job"]["id"]
            canonical = client.call("/strategy-lab/jobs", {**DEFAULT_CONFIG, "lookbacks": [8, 5, 3]})[1]
            self.assertTrue(canonical["reused"])
            self.assertEqual(canonical["job"]["id"], job_id)
            self.assertEqual(client.call("/strategy-lab/jobs", {**DEFAULT_CONFIG, "concurrency": True})[0], 422)
            job = poll(lambda: client.call("/jobs/" + job_id)[1], lambda j: j["state"] not in ("running", "queued"))
            self.assertEqual(job["state"], "completed")
            code, result = client.call("/strategy-lab/jobs/" + job_id)
            self.assertEqual(code, 200)
            self.assertEqual(len(result["evidence"]["rows"]), 93)
            self.assertEqual(len(result["review"]["opinions"]), 7)
            if sys.platform == "linux":
                self.assertTrue(result["memory_limit_enforced"])
                self.assertLess(result["telemetry"]["peak_rss_bytes"], DEFAULT_CONFIG["memory_mib"] * 1024**2)
            self.assertEqual(client.call("/jobs/" + job_id + "/result")[0], 200)
            self.assertEqual(client.call("/evidence/experiments")[0], 200)
            security = client.call("/security")[1]["data"]
            self.assertFalse(security["historical_execution"])
            gates = {g["gate"]: g["status"] for g in security["gates"]}
            self.assertEqual(gates["human-owner-approval"], "CLOSED")
            self.assertEqual(gates["native-rc10-admission-evidence"], "CLOSED")
            with closing(sqlite3.connect(Path(tmp) / "jobs" / job_id / "experiments.sqlite")) as db, db:
                db.execute("UPDATE strategy_batches SET telemetry='{}'")
            self.assertEqual(client.call("/strategy-lab/jobs/" + job_id)[0], 409)


class StrategyBrowserTests(unittest.TestCase):
    def test_strategy_lab_real_batch_and_mobile_charts(self):
        bundle = os.environ.get("AQ_LIGHTWEIGHT_BUNDLE")
        license_file = os.environ.get("AQ_LIGHTWEIGHT_LICENSE")
        if not (bundle and license_file and find_spec("playwright")):
            if os.environ.get("AQ_REQUIRE_BROWSER") == "1":
                self.fail("Playwright and verified chart assets required")
            self.skipTest("Playwright and verified chart assets required")
        from playwright.sync_api import expect, sync_playwright

        with tempfile.TemporaryDirectory() as tmp, live(
            Path(tmp), ("--bundle", bundle, "--license", license_file)
        ) as (origin, token), sync_playwright() as p, p.chromium.launch(**({"channel": os.environ["AQ_PLAYWRIGHT_CHANNEL"]} if os.environ.get("AQ_PLAYWRIGHT_CHANNEL") else {})) as browser:
            page = browser.new_page(viewport={"width": 1440, "height": 1000})
            errors = []
            page.on("pageerror", lambda err: errors.append(str(err)))
            page.goto(origin + "/#" + token)
            page.get_by_role("link", name="Strategy Research Lab").click()
            expect(page.get_by_role("heading", name="Strategy Research Lab", exact=True)).to_be_visible()
            page.get_by_role("button", name="Run synthetic batch").click()
            page.get_by_role("button", name="Load verified result").click(timeout=17000)
            expect(page.get_by_role("heading", name="Verified baseline comparison")).to_be_visible()
            expect(page.get_by_text("93", exact=True)).to_be_visible()
            expect(page.locator(".chart")).to_have_count(2)
            expect(page.get_by_text("1,250", exact=True).first).to_be_visible()
            expect(page.get_by_text("ReflectionArchivist", exact=True)).to_be_visible()
            page.get_by_label("Chart fold").select_option("3")
            expect(page.locator(".chart canvas").first).to_be_visible()
            folder = os.environ.get("AQ_STRATEGY_SCREENSHOTS")
            if folder:
                path = Path(folder)
                path.mkdir(parents=True, exist_ok=True)
                page.screenshot(path=path / "strategy-desktop.png", full_page=True)
            page.set_viewport_size({"width": 390, "height": 844})
            self.assertTrue(page.evaluate("document.documentElement.scrollWidth <= innerWidth"))
            if folder:
                page.screenshot(path=path / "strategy-mobile.png", full_page=True)
            self.assertFalse(errors)
