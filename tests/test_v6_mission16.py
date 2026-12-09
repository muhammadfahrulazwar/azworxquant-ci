"""Numerical gateway contracts, sealed benchmark comparisons and browser evidence."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
from datetime import timedelta
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from azworxquant.v6.ai_gateway import AIGateway, AttemptError, parse_registry
from azworxquant.v6.forecast_data import (
    ForecastRequest, MINUTE, SCENARIOS, approved_dev_digests,
    series_digest, synthetic_series,
)
from azworxquant.v6.forecast_lab import (
    council_forecast_evidence, gateway_candidate, infer, metrics, read_benchmark, run_benchmark,
)
from azworxquant.v6.prediction import chronos
from azworxquant.v6.runtime import build_fixture_ledger, run_research_pipeline
from azworxquant.v6.learning import verified_council_runs
from tools.run_mission16_forecast import dashboard, mock_candidate
from tools.run_mission16_remote_smoke import run_smoke

ROOT = Path(__file__).resolve().parents[1]


def config():
    raw = json.loads((ROOT / "configs/forecast_gateway.example.json").read_text())
    raw["mode"] = "free-only"
    raw["limits"]["requests"] = 4
    p = raw["providers"][0]
    p.update(enabled=True, models={"owner/model-v1": {"tier": "free"}}, max_retries=3)
    p["limits"]["requests"] = 4
    return raw


def request(start=0, *, partition="development"):
    data = synthetic_series("trend", partition)
    window = data[start:start+6]
    return ForecastRequest("dedicated_forecast", "owner/model-v1", "trend", partition,
                           series_digest(data), window, window[-1].available_at,
                           2, (0.1, 0.9), execution="mock")


def response(body, transform=None):
    req = json.loads(body)
    value = {
        "model": req["model"], "origin_utc": req["origin_utc"], "point_statistic": req["point_statistic"],
        "revision": "revision-1", "points": [1900.5] * req["horizon"],
        "quantiles": [{"level": q, "values": [1900 + q] * req["horizon"]} for q in req["quantiles"]],
    }
    if transform:
        transform(value)
    return json.dumps(value).encode()


class ForecastTests(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ, {"AQ_FORECAST_API_KEY": "mock-forecast-credential"})
        env.start()
        self.addCleanup(env.stop)
        self.raw = config()

    def gateway(self, transport=None, paid=False):
        return AIGateway(parse_registry(self.raw), transport=transport or (lambda _, __, ___, body: response(body)),
                         paid_authorized=paid)

    def test_multiple_profiles_model_alias_and_budget_metadata(self):
        original = self.raw["providers"][0]
        original["model_aliases"] = {"owner/model-v1": "canonical/model-1"}
        original["forecast_revision"] = "revision-1"
        self.raw["providers"].append({
            **original, "id": "other", "api_base_url": "https://another.example.invalid/v2",
            "api_key_env_var": "AQ_FORECAST_OTHER", "model_aliases": {},
        })

        def transport(profile, path, key, body):
            self.assertEqual(key, "mock-forecast-credential")
            self.assertEqual(path, "/predict")
            self.assertNotIn(b"dataset", body)
            self.assertNotIn(b"holdout", body)
            return response(body, lambda v: v.update(model="canonical/model-1"))

        gw = self.gateway(transport)
        values, meta = gw.forecast(request())
        self.assertEqual(values.points, (1900.5, 1900.5))
        self.assertEqual(meta["returned_model"], "canonical/model-1")
        self.assertEqual(meta["requested_model"], "owner/model-v1")
        self.assertEqual(meta["execution_mode"], "mock")
        self.assertEqual(meta["model_revision"], "revision-1")
        self.assertEqual(meta["estimated_nano_usd"], 0)
        self.assertNotIn("mock-forecast-credential", json.dumps(meta))

    def test_capability_validation(self):
        p = self.raw["providers"][0]
        p["protocol"] = "openai-compatible"
        with self.assertRaises(ValueError):
            parse_registry(self.raw)
        p["protocol"] = "numerical-forecast-v1"
        p["forecast_max_horizon"] = 1
        with self.assertRaisesRegex(AttemptError, "forecast_capability_mismatch"):
            self.gateway().forecast(request())

    def test_forecast_response_validation(self):
        transforms = (
            lambda v: v.update(model="wrong-model"), lambda v: v.update(points=[1]),
            lambda v: v.update(points=[float("inf"), 1]), lambda v: v.update(origin_utc="2099"),
            lambda v: v.update(point_statistic="median"), lambda v: v.update(quantiles=[]),
            lambda v: v["quantiles"][0].update(values=[2000, 2000]),
            lambda v: v["quantiles"][0].update(level=True),
        )
        for transform in transforms:
            with self.subTest(transform=transform):
                gateway = self.gateway(lambda _, __, ___, body: response(body, transform))
                with self.assertRaisesRegex(AttemptError, "invalid_response"):
                    gateway.forecast(request())
                self.assertEqual(gateway.usage_report()["session"]["attempts"], 1)

    def test_provenance_causality_volume_and_execution(self):
        req = request()
        self.assertEqual(set(approved_dev_digests()), set(SCENARIOS))
        with self.assertRaises(ValueError):
            replace(req, features=("close", "volume"))
        with self.assertRaises(ValueError):
            replace(req, quantiles=(0.9, 0.1))
        with self.assertRaises(ValueError):
            replace(req, origin=req.origin.replace(tzinfo=None))
        with self.assertRaises(ValueError):
            replace(req, window=(*req.window[:-1], replace(req.window[-1], available_at=req.origin+MINUTE)))
        gateway = self.gateway(lambda *_: self.fail("forbidden outbound inference"))
        for invalid in (request(partition="holdout"), replace(req, dataset_sha256="a"*64),
                        replace(req, window=(replace(req.window[0], close=1.0), *req.window[1:]))):
            with self.assertRaises(ValueError):
                gateway.forecast(invalid)
        with self.assertRaisesRegex(AttemptError, "forecast_profile_mismatch"):
            gateway.forecast(replace(req, execution="remote"))
        self.assertEqual(gateway.usage_report()["session"]["attempts"], 0)

    def test_atomic_budget_and_duplicate_inference(self):
        self.raw["limits"]["requests"] = 1
        gw = self.gateway()
        with ThreadPoolExecutor(max_workers=5) as pool:
            results = list(pool.map(lambda _: gw.forecast(request())[1]["execution_mode"], range(5)))
        self.assertEqual(results.count("mock"), 1)
        self.assertEqual(results.count("cached"), 4)
        with self.assertRaisesRegex(AttemptError, "budget_exhausted"):
            gw.forecast(request(1))

    def test_paid_and_token_caps(self):
        raw = self.raw
        raw["mode"] = "budget-controlled"
        p = raw["providers"][0]
        p["models"]["owner/model-v1"] = {"tier": "paid", "fixed_nano_usd": 10}
        p["limits"]["spend_nano_usd"] = 10
        raw["limits"]["spend_nano_usd"] = 10
        with self.assertRaisesRegex(AttemptError, "paid_usage_blocked"):
            self.gateway().forecast(request())
        gw = self.gateway(paid=True)
        self.assertEqual(gw.forecast(request())[1]["estimated_nano_usd"], 10)
        with self.assertRaisesRegex(AttemptError, "budget_exhausted"):
            gw.forecast(request(1))
        raw["limits"]["tokens"] = 1
        with self.assertRaisesRegex(AttemptError, "budget_exhausted"):
            self.gateway(paid=True).forecast(request())

    def test_reported_cost_overage_stops_further_forecasts(self):
        gateway = self.gateway(lambda _, __, ___, body: response(
            body, lambda v: v.update(reported_cost_nano_usd=1)
        ))
        _, meta = gateway.forecast(request())
        self.assertEqual(meta["reported_cost_nano_usd"], 1)
        self.assertEqual(meta["estimated_nano_usd"], 0)
        self.assertTrue(gateway.usage_report()["session"]["overage"])
        with self.assertRaisesRegex(AttemptError, "budget_exhausted"):
            gateway.forecast(request(1))

    def test_sealed_journal_coalesces_independent_connections(self):
        with tempfile.TemporaryDirectory() as tmp:
            candidate = mock_candidate("mean")
            calls = []

            def predict(req):
                calls.append(req.origin)
                return candidate.predict(req)

            def run():
                with closing(sqlite3.connect(Path(tmp) / "lab.sqlite", timeout=10)) as db:
                    return run_benchmark(db, (replace(candidate, predict=predict),), scenarios=("trend",))

            with ThreadPoolExecutor(max_workers=2) as pool:
                first, second = list(pool.map(lambda _: run(), range(2)))
            self.assertEqual(first["id"], second["id"])
            self.assertEqual(len(calls), first["eligible_origins"])
            self.assertEqual(len(calls), len(set(calls)))

    def test_smoke_authorization_and_no_retries(self):
        def failing(*_):
            raise AttemptError("timeout")

        gw = self.gateway(failing)
        args = (gw, "dedicated_forecast", "owner/model-v1")
        with self.assertRaisesRegex(AttemptError, "authorization_required"):
            run_smoke(*args, endpoint_authorized=False, cost_authorized=True, mode="mock")
        self.assertEqual(gw.usage_report()["session"]["attempts"], 0)
        with self.assertRaisesRegex(AttemptError, "timeout"):
            run_smoke(*args, endpoint_authorized=True, cost_authorized=True, mode="mock")
        self.assertEqual(gw.usage_report()["session"]["attempts"], 1)

    def test_missing_and_invalid_chronos_artifacts(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(ValueError, "unverified model artifact"):
                chronos(Path(tmp))
            (Path(tmp) / "config.json").write_text("{}")
            with self.assertRaisesRegex(ValueError, "unverified model artifact"):
                chronos(Path(tmp))

    def test_metrics_and_matched_population(self):
        result = metrics([({"prediction": 8, "baseline": 9}, 10), ({"prediction": 11, "baseline": 9}, 10)])
        self.assertEqual(result["mae"], 1.5)
        self.assertAlmostEqual(result["rmse"], (2.5)**0.5)
        self.assertEqual(result["direction_accuracy"], 0.5)
        with closing(sqlite3.connect(":memory:")) as db:
            report = run_benchmark(db, (mock_candidate("mean"),), scenarios=("trend", "gaps"))
            self.assertGreater(report["matched_origins"], 0)
            self.assertGreater(report["eligible_origins"], report["matched_origins"])
            self.assertTrue(all(m["matched"] == report["matched_origins"] for m in report["models"]))
            self.assertGreater(report["models"][2]["interval_coverage"], 0)
            self.assertEqual(run_benchmark(db, (mock_candidate("mean"),), scenarios=("trend", "gaps"))
                             ["execution_mode"], "cached")
            db.execute("UPDATE predictions SET outcome='tampered' WHERE id=(SELECT MIN(id) FROM predictions)")
            with self.assertRaisesRegex(ValueError, "integrity"):
                read_benchmark(db, report["id"])

    def test_gateway_candidate_benchmark_limits_population(self):
        self.raw["limits"]["requests"] = 2
        gateway = self.gateway()
        candidate = gateway_candidate(gateway, "dedicated_forecast", "owner/model-v1", execution="mock")
        with closing(sqlite3.connect(":memory:")) as db:
            report = run_benchmark(db, (candidate,), scenarios=("trend",))
            m = report["models"][2]
            self.assertEqual(m["matched"], 2)
            self.assertEqual(m["api_attempts"], 2)
            self.assertGreater(m["failures"]["budget_exhausted"], 0)
            self.assertEqual({row["matched"] for row in report["models"]}, {2})

    def test_late_forecasts_never_score_and_statistic_must_match(self):
        def late(candidate, req, provenance):
            result, latency = infer(candidate, req, provenance)
            if candidate.model == "mock-linear":
                result["available_at"] = (req.origin + timedelta(minutes=10)).isoformat()
            return result, latency

        with closing(sqlite3.connect(":memory:")) as db:
            with patch("azworxquant.v6.forecast_lab.infer", side_effect=late):
                report = run_benchmark(db, (mock_candidate("mean"),), scenarios=("gaps",))
            self.assertEqual(report["matched_origins"], 0)
            self.assertGreater(report["models"][2]["late"], 0)
            self.assertIsNone(report["models"][2]["metrics"])
            with self.assertRaises(ValueError):
                run_benchmark(db, (mock_candidate("median"),))

    def test_council_ingests_only_verified_development_summary(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            journal = root / "lab.sqlite"
            with closing(sqlite3.connect(journal)) as db:
                lab = run_benchmark(db, (mock_candidate("mean"),), scenarios=("trend",))
                holdout = run_benchmark(db, partition="holdout", scenarios=("trend",))
            with self.assertRaisesRegex(ValueError, "development"):
                council_forecast_evidence(holdout)
            ledger = root / "ledger.sqlite"
            runs = build_fixture_ledger(ledger, engine_mode="stdlib-reference")["runs"]
            run_research_pipeline(
                ledger_path=ledger, registry_path=root / "registry.sqlite", memory_path=root / "memory.sqlite",
                vault_dir=root / "vault", cycles=[{"champion_id": runs["S0:window-a:holdout"],
                    "challenger_id": runs["S1:window-a:holdout"], "observation_id": runs["S1:window-a:dev"]}],
                forecast_lab=(journal, lab["id"]),
            )
            opinion = next(o for o in verified_council_runs(root / "memory.sqlite")[0]["opinions"]
                           if o["role"] == "PredictionAnalyst")
            self.assertIn("Synthetic lab matched=", opinion["summary"])
            self.assertNotIn("holdout", opinion["summary"])
            self.assertFalse(opinion["limits_mutable"])


class ForecastBrowserTests(unittest.TestCase):
    def test_forecasting_lab_in_chromium(self):
        bundle = os.environ.get("AQ_LIGHTWEIGHT_BUNDLE")
        license_file = os.environ.get("AQ_LIGHTWEIGHT_LICENSE")
        if not bundle or not license_file:
            if os.environ.get("AQ_REQUIRE_BROWSER") == "1":
                self.fail("verified chart assets required")
            self.skipTest("verified chart assets required")
        from playwright.sync_api import sync_playwright
        from tests.v6_browser_fixture import generated_page

        with tempfile.TemporaryDirectory() as tmp, sync_playwright() as playwright:
            root = Path(tmp)
            journal = root / "lab.sqlite"
            with closing(sqlite3.connect(journal)) as db:
                lab = run_benchmark(db, (mock_candidate("mean"),), scenarios=("trend",))
            output = root / "lab.html"
            dashboard(journal, lab["id"], output, Path(bundle), Path(license_file))
            with playwright.chromium.launch(**({"channel": os.environ["AQ_PLAYWRIGHT_CHANNEL"]} if os.environ.get("AQ_PLAYWRIGHT_CHANNEL") else {})) as browser:
                page = browser.new_page(viewport={"width": 1440, "height": 1100})
                errors = []
                page.on("pageerror", lambda error: errors.append(str(error)))
                with generated_page(output) as url:
                    page.goto(url)
                page.locator("html[data-ready=true]").wait_for(state="attached")
                self.assertTrue(page.locator("#forecast-lab").is_visible())
                self.assertEqual(page.locator("#lab-models tr").count(), 3)
                page.locator("#lab-series").select_option(label="fixture / mock-linear · trend")
                self.assertGreater(page.locator("#lab-points tr").count(), 0)
                self.assertIn("190", page.locator("#lab-points").inner_text())
                self.assertEqual(errors, [])
                screenshot = os.environ.get("AQ_FORECAST_SCREENSHOT")
                if screenshot:
                    page.locator("#forecast-lab").screenshot(path=screenshot)
