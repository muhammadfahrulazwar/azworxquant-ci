"""Mission 19 integrity, provider, Council and real Terminal tests."""
from contextlib import closing
from dataclasses import replace
from importlib.util import find_spec
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from azworxquant.v6.macro import (DEMO_AS_OF, INDICATORS, MacroLedger, analyst_evidence,
                                 fixture_rows, registry, seed_fixture, snapshot, utc)
from azworxquant.v6.macro_providers import (FixtureProvider, FredExportProvider, load_profiles,
                                           provider_status)
from test_v6_mission15 import DATASET, EVIDENCE, KEYS, configuration, reply
from test_v6_mission18 import Client, live, poll

REPO = Path(__file__).resolve().parents[1]
CONFIG = REPO / "configs/macro_providers.example.json"
PRE_RELEASE = "2025-05-13T12:40:00Z"
LATE = "2025-06-12T12:31:00Z"


class MacroCoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.path = self.root / "macro.sqlite"
        self.ledger = seed_fixture(self.path)

    def report(self, timestamp):
        return snapshot(self.ledger.as_of(timestamp), timestamp)

    def test_registry_contract_and_decimal_schema(self):
        cpi = INDICATORS["CPIAUCSL"]
        self.assertEqual(len(INDICATORS), 16)
        self.assertTrue(cpi.source.endswith(cpi.id))
        with self.assertRaises(ValueError):
            registry([cpi, cpi])
        for change in ({"indicator": "unapproved"}, {"period": "2025-01-02"}, {"actual": float("nan")},
                       {"acquired": "2025-05-01T12:00"}, {"published": "2029-01-01T00:00:00Z"},
                       {"status": "scheduled"}, {"publication_verified": "true"}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                replace(fixture_rows()[0], **change)

    def test_delayed_release_is_invisible_until_acquisition(self):
        report = self.report(PRE_RELEASE)
        self.assertEqual(report["observations"]["CPIAUCSL"]["period"], "2025-03-01")
        row = next(row for row in report["calendar"] if row["release_id"] == "fixture:CPIAUCSL:2025-04-01")
        self.assertEqual((row["status"], row["delayed"], row["actual"]), ("scheduled", True, None))
        self.assertEqual(self.report("2025-05-13T12:44:59.999999Z")["observations"]["CPIAUCSL"]["actual"], "318.7")
        self.assertEqual(self.report("2025-05-13T12:45:00Z")["observations"]["CPIAUCSL"]["actual"], "319.3")
        row = replace(fixture_rows()[3], acquired="2025-05-13T13:00:00Z")
        self.assertFalse(snapshot([row], "2025-05-13T12:50:00Z")["observations"])

    def test_revisions_and_holdout_are_isolated(self):
        earlier = self.report(DEMO_AS_OF)
        earlier_cpi = [r for r in earlier["history"] if r["period"] == "2025-04-01" and r["indicator"] == "CPIAUCSL"]
        self.assertEqual([r["vintage"] for r in earlier_cpi], ["initial"])
        latest = self.report(LATE)
        vintages = [r for r in latest["history"] if r["period"] == "2025-04-01" and r["indicator"] == "CPIAUCSL"]
        self.assertEqual([r["actual"] for r in vintages], ["319.3", "319.8"])
        self.assertEqual(vintages[-1]["revised_previous"], "318.8")
        self.assertEqual(latest["observations"]["CPIAUCSL"]["actual"], "320.1")
        self.assertNotIn("555", [row["actual"] for row in latest["history"]])
        self.assertEqual(self.ledger.as_of(LATE, partition="holdout")[0].actual, "555")
        self.assertEqual(snapshot(fixture_rows(), DEMO_AS_OF), earlier)

    def test_late_acquisition_of_an_older_vintage_cannot_roll_back_revision(self):
        rows = fixture_rows()
        initial = next(r for r in rows if r.release_id == "fixture:CPIAUCSL:2025-04-01" and r.vintage == "initial")
        revision = next(r for r in rows if r.vintage == "revision-1")
        old = replace(initial, acquired="2025-06-13T12:00:00Z")
        self.assertEqual(snapshot([revision, old], "2025-06-14T00:00:00Z")["observations"]["CPIAUCSL"]["actual"], "319.8")

    def test_dst_uses_explicit_instant(self):
        winter = utc("2025-02-12T08:30:00-05:00")
        summer = utc("2025-03-12T08:30:00-04:00")
        self.assertEqual((winter.hour, summer.hour), (13, 12))
        self.assertEqual(self.report("2025-03-12T08:29:59-04:00")["observations"]["CPIAUCSL"]["period"], "2025-01-01")
        self.assertEqual(self.report(summer)["observations"]["CPIAUCSL"]["period"], "2025-02-01")

    def test_idempotency_conflict_atomicity_and_integrity(self):
        rows = fixture_rows()
        self.ledger.publish(rows)
        with self.assertRaises(ValueError):
            self.ledger.publish((replace(rows[0], vintage="rolled-back"), replace(rows[0], actual="17")))
        self.assertFalse(any(r.vintage == "rolled-back" for r in self.ledger.as_of(LATE)))
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("UPDATE macro_release_v1 SET payload='{}' WHERE vintage='initial'")
        with self.assertRaisesRegex(ValueError, "integrity"):
            self.ledger.as_of(DEMO_AS_OF)

    def test_deterministic_features_missing_and_stale(self):
        report = self.report(DEMO_AS_OF)
        values = {(f["indicator"], f["name"]): f["value"] for f in report["features"]}
        self.assertEqual(values[("CPIAUCSL", "MoM")], "0.188265")
        self.assertEqual(values[("CPIAUCSL", "YoY")], "3.000000")
        self.assertEqual(values[("DGS10", "10Y–2Y spread")], "0.45")
        self.assertEqual(values[("DFII10", "change")], "0.08")
        self.assertIn("ICSA", report["missing"])
        self.assertIn("DGS10", self.report(LATE)["stale"])
        self.assertEqual(self.report("2020-01-01T00:00:00Z")["status"], "unavailable")

    def test_consensus_requires_independent_timestamped_source(self):
        row = replace(fixture_rows()[3], kind="observed")
        fields = {"consensus": "319.1", "consensus_at": "2025-05-12T10:00:00Z"}
        with self.assertRaises(ValueError):
            replace(row, **fields, consensus_source=row.source)
        with self.assertRaises(ValueError):
            replace(row, consensus="319.1", consensus_at=row.published, consensus_source="separate")
        observation = replace(row, **fields, consensus_source="permitted consensus fixture")
        features = snapshot([observation], DEMO_AS_OF)["features"]
        self.assertEqual([(f["name"], f["value"]) for f in features], [("surprise", "0.2")])
        with self.assertRaises(ValueError):
            analyst_evidence(snapshot([observation], DEMO_AS_OF))

    def test_provider_contract_rights_and_no_network(self):
        profile, = load_profiles(CONFIG)
        export = self.root / "fred.json"
        export.write_text(json.dumps({"observations": [
            {"date": period, "value": value, "realtime_start": "2025-05-13", "realtime_end": "2025-05-13"}
            for period, value in [("2025-04-01", "319.300"), ("2025-05-01", ".")]
        ]}))
        with self.assertRaisesRegex(ValueError, "retention"):
            FredExportProvider(profile, export, indicator="CPIAUCSL", acquired=DEMO_AS_OF)
        with patch("socket.socket", side_effect=AssertionError("network forbidden")):
            provider = FredExportProvider(replace(profile, retain=True), export,
                                          indicator="CPIAUCSL", acquired=DEMO_AS_OF)
            rows = provider.observations("CPIAUCSL")
        self.assertEqual([(r.kind, r.actual, r.available) for r in rows],
                         [("observed", "319.300", None), ("observed", None, None)])
        self.assertFalse(snapshot(rows, DEMO_AS_OF)["observations"])
        with self.assertRaises(ValueError):
            provider.observations("DFII10")
        for overrides in ({"endpoint": "https://localhost/secret"}, {"request_budget": 1},
                          {"redistribute": True}, {"credential_env": "PLAINTEXT"}):
            with self.assertRaises(ValueError):
                replace(profile, **overrides)
        self.assertTrue(all(row.partition == "development" for row in FixtureProvider().observations("CPIAUCSL")))

    def test_credential_redaction_and_optional_dependency_absence(self):
        profile, = load_profiles(CONFIG)
        with patch.dict(os.environ, {profile.credential_env: "fred-secret"}), patch(
                "azworxquant.v6.macro_providers.find_spec", return_value=None):
            statuses = provider_status([profile])
        output = json.dumps(statuses)
        self.assertNotIn("fred-secret", output)
        self.assertNotIn(profile.credential_env, output)
        self.assertNotIn(profile.credential_env, repr(profile))
        self.assertFalse(statuses[-1]["optional_package_present"])
        self.assertEqual(statuses[-1]["availability"], "deferred")

    def test_gateway_mock_uses_verified_macro_subset_and_budget(self):
        from azworxquant.v6.ai_gateway import AIGateway, parse_registry
        captured = []
        def transport(profile, path, key, body):
            captured.append((profile.id, path, body))
            return reply(json.loads(body)["model"], content='{"summary":"Mock reads synthetic macro", "limits_mutable":false}')

        macro = analyst_evidence(self.report(DEMO_AS_OF))
        evidence = {**EVIDENCE, "macro": macro}
        cfg = configuration()
        cfg["limits"]["requests"] = 1
        with patch.dict(os.environ, KEYS), patch("socket.create_connection", side_effect=AssertionError("network")):
            gateway = AIGateway(parse_registry(cfg), transport=transport)
            exp = "c" * 64
            with self.assertRaisesRegex(ValueError, "approved fixture"):
                gateway.register_development_observation(exp, DATASET, {**evidence, "macro": {**macro, "status": "invented"}})
            gateway.register_development_observation(exp, DATASET, evidence)
            context = {"experiment_id": exp, "dataset": DATASET, "synthetic_authorized": True,
                       "provenance_source": "approved-synthetic-fixture", "record": {"observe": {}}}
            result = gateway.synthesize("MacroAnalyst", context)
            self.assertEqual(result["execution_mode"], "mock-ai")
            self.assertEqual(gateway.synthesize("StructureAnalyst", context)["fallback_reason"], "budget_exhausted")
            inactive = AIGateway(parse_registry(cfg))
            inactive.register_development_observation(exp, DATASET, evidence)
            self.assertEqual(inactive._approved_input(context).mock_macro, ())
        self.assertEqual(len(captured), 1)
        self.assertEqual(captured[0][1], "/chat/completions")
        for text in (b"synthetic_macro", b"CPIAUCSL", b"319.3"):
            self.assertIn(text, captured[0][2])
        self.assertNotIn(b"555", captured[0][2])
        self.assertNotIn(b"secret", captured[0][2])


class MacroTerminalAPITests(unittest.TestCase):
    def test_typed_authorized_api_and_historical_gates(self):
        with tempfile.TemporaryDirectory() as tmp, live(Path(tmp), ("--macro-config", CONFIG)) as (origin, token):
            client = Client(origin)
            self.assertEqual(client.call("/macro/summary")[0], 401)
            client.login(token)
            self.assertEqual(client.call("/macro/summary", headers={"Origin": "https://other.invalid"})[0], 403)
            for query in ("as_of=2025-01-01", "as_of=1747404000", "partition=holdout", "url=https://invalid"):
                self.assertEqual(client.call("/macro/summary?" + query)[0], 422)
            capabilities = client.call("/macro/capabilities")[1]
            self.assertFalse(capabilities["live_acquisition"])
            self.assertFalse(capabilities["live_inference"])
            self.assertNotIn("AZWORX_MACRO_FRED_KEY", json.dumps(capabilities))
            self.assertEqual(len(client.call("/macro/indicators")[1]), 16)
            code, response = client.call("/macro/summary?as_of=" + PRE_RELEASE)
            self.assertEqual(code, 200)
            self.assertEqual(response["observations"]["CPIAUCSL"]["actual"], "318.7")
            self.assertIn("Mock response", response["mock_interpretation"])
            self.assertIsNone(response["interpretation"])
            self.assertEqual(client.call("/macro/summary?as_of=2020-01-01T00:00:00Z")[1]["status"], "unavailable")
            self.assertFalse(client.call("/security")[1]["data"]["historical_execution"])
            gates = {g["gate"]: g["status"] for g in client.call("/security")[1]["data"]["gates"]}
            self.assertEqual(len(gates), 3)
            self.assertEqual(gates["human-owner-approval"], "CLOSED")
            self.assertEqual(gates["native-rc10-admission-evidence"], "CLOSED")
            from tools.mission14_pilot import native_gate
            self.assertEqual(gates["native-rc10-publication-age"], native_gate()["status"])
            with closing(sqlite3.connect(Path(tmp) / "jobs/macro-fixture.sqlite")) as db, db:
                db.execute("DELETE FROM macro_release_v1 WHERE vintage='initial'")
            self.assertEqual(client.call("/macro/summary"), (409, {"error": "artifact_integrity_failed"}))

    def test_worker_council_persists_seven_roles_and_synthetic_macro(self):
        with tempfile.TemporaryDirectory() as tmp, live(Path(tmp)) as (origin, token):
            client = Client(origin)
            client.login(token)
            job = {"kind": "council", "dataset": "xauusd-fixture", "strategy": "S1", "engine": "stdlib-reference"}
            code, result = client.call("/jobs", job)
            self.assertEqual(code, 202)
            job_id = result["job"]["id"]
            state = poll(lambda: client.call("/jobs/" + job_id)[1],
                         lambda row: row["state"] not in ("queued", "running"))
            self.assertEqual(state["state"], "completed")
            from azworxquant.v6.learning import verified_council_runs
            run, = verified_council_runs(Path(tmp) / "jobs" / job_id / "memory.sqlite")
            self.assertEqual(len(run["opinions"]), 7)
            macro = next(op for op in run["opinions"] if op["role"] == "MacroAnalyst")
            self.assertEqual(macro["execution_mode"], "deterministic-fallback")
            evidence = macro["macro_evidence"]
            self.assertEqual(evidence["partition"], "development")
            self.assertTrue(evidence["observations"])
            self.assertTrue(evidence["as_of"].startswith("2026-01-05"))
            self.assertTrue(all(row["kind"] == "synthetic" and row["point_in_time"] for row in evidence["observations"]))
            self.assertIsNone(evidence["interpretation"])


class MacroBrowserTests(unittest.TestCase):
    def test_macro_navigation_charts_and_responsive_screenshots(self):
        bundle = os.environ.get("AQ_LIGHTWEIGHT_BUNDLE")
        license_file = os.environ.get("AQ_LIGHTWEIGHT_LICENSE")
        if not (bundle and license_file and find_spec("playwright")):
            if os.environ.get("AQ_REQUIRE_BROWSER") == "1":
                self.fail("Playwright and verified chart assets required")
            self.skipTest("Playwright and verified chart assets required")
        from playwright.sync_api import expect, sync_playwright

        with tempfile.TemporaryDirectory() as tmp, live(
            Path(tmp), ("--bundle", bundle, "--license", license_file, "--macro-config", CONFIG)
        ) as (origin, token), sync_playwright() as p, p.chromium.launch(**({"channel": os.environ["AQ_PLAYWRIGHT_CHANNEL"]} if os.environ.get("AQ_PLAYWRIGHT_CHANNEL") else {})) as browser:
            page = browser.new_page(viewport={"width": 1440, "height": 1000}, timezone_id="Asia/Jakarta")
            errors = []
            page.on("pageerror", lambda err: errors.append(str(err)))
            page.goto(origin + "/#" + token)
            page.get_by_role("link", name="Macro Intelligence").click()
            expect(page.get_by_role("heading", name="Macro Intelligence", exact=True)).to_be_visible()
            expect(page.get_by_text("Synthetic development evidence", exact=False)).to_be_visible()
            expect(page.get_by_role("heading", name="Observation and revision history")).to_be_visible()
            expect(page.locator(".chart")).to_have_count(2)
            expect(page.get_by_text("Mock response:", exact=False)).to_be_visible()
            expect(page.get_by_role("cell", name="scheduled · delayed", exact=True)).to_have_count(0)
            expect(page.get_by_role("cell", name="published · delayed", exact=True)).to_have_count(2)
            expect(page.get_by_role("columnheader", name="Scheduled (Asia/Jakarta)")).to_be_visible()
            cutoff = page.get_by_label("Research timestamp", exact=False)
            cutoff.fill(PRE_RELEASE)
            page.get_by_role("button", name="Apply as-of timestamp").click()
            expect(page.get_by_role("cell", name="scheduled · delayed", exact=True)).to_be_visible()
            expect(page.get_by_role("cell", name="319.3", exact=True)).to_have_count(0)
            cutoff.fill(LATE)
            page.get_by_role("button", name="Apply as-of timestamp").click()
            expect(page.get_by_role("cell", name="revision-1", exact=True)).to_be_visible()
            expect(page.get_by_role("cell", name="319.8", exact=True)).to_be_visible()
            expect(page.get_by_role("cell", name="555", exact=True)).to_have_count(0)
            expect(page.get_by_role("cell", name="synthetic · stale", exact=True).first).to_be_visible()
            output = os.environ.get("AQ_MACRO_SCREENSHOTS")
            if output:
                directory = Path(output)
                directory.mkdir(parents=True, exist_ok=True)
                page.screenshot(path=directory / "macro-desktop.png", full_page=True)
            page.set_viewport_size({"width": 390, "height": 844})
            self.assertTrue(page.evaluate("document.documentElement.scrollWidth <= innerWidth"))
            expect(page.locator(".chart canvas").first).to_be_visible()
            if output:
                page.screenshot(path=directory / "macro-mobile.png", full_page=True)
            self.assertFalse(errors)
