"""Mission 21 replay, safety boundaries and real Terminal coverage."""
from contextlib import closing
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from azworxquant.v6 import orchestrator as research
from azworxquant.v6.terminal_jobs import Jobs
from test_v6_mission18 import Client, live, poll


class Interrupted(Exception):
    pass


class SessionTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def test_three_cycles_and_development_provenance(self):
        trace = research.run(self.root, research.configuration({}))
        self.assertEqual(trace[-1]["output"], {"stop": "maximum_cycle_count", "completed_cycles": 3})
        features = next(r["output"] for r in trace if r["stage"] == "features")
        forecast = next(r["output"] for r in trace if r["stage"] == "forecast")
        self.assertEqual(features["source"]["sha256"], forecast["source_sha256"])
        self.assertTrue(all(o["origin"] < o["resolved_at"] <= forecast["available_at"] for o in forecast["outcomes"]))
        episodes = research.verified_episodes(self.root / "memory.sqlite")
        self.assertEqual(len(episodes), 3)
        self.assertTrue(any(row["status"] == "rejected" for row in episodes))
        for row in (r for r in trace if r["stage"] == "experiment"):
            batch = research.read_batch(self.root, row["output"]["batch"])
            self.assertEqual(batch["evidence"]["holdout_runs"], 0)

    def test_resume_multiple_boundaries_without_duplicate_execution(self):
        cfg = research.configuration({"max_cycles": 1})

        def interrupt_at(stage):
            def interrupt(record):
                if record["stage"] == stage:
                    raise Interrupted
            return interrupt

        with self.assertRaises(Interrupted):
            research.run(self.root, cfg, after_checkpoint=interrupt_at("features"))
        with self.assertRaises(Interrupted):
            research.run(self.root, cfg, after_checkpoint=interrupt_at("experiment"))
        with patch.object(research.lab, "execute", side_effect=AssertionError("duplicate simulation")):
            trace = research.run(self.root, cfg)
        self.assertEqual(trace[-1]["output"]["completed_cycles"], 1)
        self.assertEqual(sum(r["stage"] == "experiment" for r in trace), 1)
        self.assertEqual(len(research.verified_episodes(self.root / "memory.sqlite")), 1)

    def test_interruption_between_artifact_and_checkpoint_uses_cache(self):
        cfg = research.configuration({"max_cycles": 1})
        original = research.append

        def interrupt(*args, **kwargs):
            if args[4] == "experiment":
                raise Interrupted
            return original(*args, **kwargs)

        with patch.object(research, "append", side_effect=interrupt), self.assertRaises(Interrupted):
            research.run(self.root, cfg)
        with patch.object(research.lab, "execute", side_effect=AssertionError("duplicate replay")):
            trace = research.run(self.root, cfg)
        self.assertEqual(next(r for r in trace if r["stage"] == "experiment")["mode"], "cached")

    def test_uncertain_provider_attempt_fails_closed(self):
        cfg = research.configuration({"mode": "mock"})
        with patch.object(research, "council", side_effect=Interrupted), self.assertRaises(Interrupted):
            research.run(self.root, cfg)
        with patch.object(research, "council", side_effect=AssertionError("retried mock call")):
            trace = research.run(self.root, cfg)
        self.assertEqual(trace[-1]["output"]["stop"], "uncertain_provider_attempt")

    def test_mock_routes_and_shared_budget(self):
        cfg = research.configuration({"mode": "mock", "request_budget": 9})
        trace = research.run(self.root, cfg)
        rows = [r["output"] for r in trace if r["stage"] == "council"]
        self.assertEqual({o["provider"] for o in rows[0]["opinions"]}, {"mock-a", "mock-b"})
        self.assertEqual([r["usage"]["attempts"] for r in rows], [7, 2])
        self.assertEqual(trace[-1]["output"]["stop"], "request_budget_exhausted")
        self.assertEqual(trace[-1]["output"]["completed_cycles"], 1)

    def test_mock_transient_failure_uses_only_approved_fallback(self):
        from azworxquant.v6.ai_gateway import AttemptError

        cfg = research.configuration({"mode": "mock", "max_cycles": 1, "request_budget": 8,
                                      "fallback_roles": ["MacroAnalyst"]})
        respond = research.mock_transport

        def one_failure(profile, path, key, body):
            if profile.id == "mock-a" and b"MacroAnalyst" in body:
                raise AttemptError("timeout")
            return respond(profile, path, key, body)

        with patch.object(research, "mock_transport", one_failure):
            trace = research.run(self.root, cfg)
        self.assertEqual(trace[-1]["output"]["completed_cycles"], 1)
        attempts = next(r["output"]["attempts"] for r in trace if r["stage"] == "council")
        self.assertEqual(len(attempts), 8)
        self.assertEqual(attempts[0]["result"], "timeout")
        self.assertEqual(attempts[1]["provider"], "mock-b")
        self.assertTrue(attempts[1]["fallback"])

    def test_mock_decoder_rejects_malformed_opinions(self):
        from azworxquant.v6.ai_gateway import OpenAICompatibleAdapter

        cfg = research.configuration({"mode": "mock"})
        with patch.object(OpenAICompatibleAdapter, "decode", side_effect=ValueError("invalid")):
            trace = research.run(self.root, cfg)
        self.assertEqual(trace[-1]["output"]["stop"], "invalid_response")
        self.assertEqual(trace[-2]["output"]["usage"]["attempts"], 1)
        self.assertFalse((self.root / "experiments.sqlite").exists())

    def test_token_reservation_stops_before_mock_transport(self):
        trace = research.run(self.root, research.configuration({"mode": "mock", "token_budget": 1}))
        self.assertEqual(trace[-1]["output"]["stop"], "token_budget_exhausted")
        self.assertEqual(trace[-2]["output"]["usage"]["attempts"], 0)

    def test_unavailable_required_evidence(self):
        cfg = research.configuration({"required_evidence": ["macro"]})
        trace = research.run(self.root, cfg)
        self.assertEqual(trace[-2]["status"], "unavailable")
        self.assertEqual(trace[-1]["output"]["stop"], "required_evidence_unavailable")
        self.assertFalse((self.root / "experiments.sqlite").exists())

    def test_operator_cancelled(self):
        cfg = research.configuration({})
        cancelled = False

        def stop_after(record):
            nonlocal cancelled
            cancelled = record["stage"] == "features" or cancelled

        trace = research.run(self.root, cfg, cancelled=lambda: cancelled, after_checkpoint=stop_after)
        self.assertEqual(trace[-1]["output"]["stop"], "operator_cancelled")
        self.assertEqual(trace[-1]["output"]["completed_cycles"], 0)
        self.assertFalse((self.root / "experiments.sqlite").exists())

    def test_reject_untrusted_proposal_before_replay(self):
        cfg = research.configuration({})
        with patch.object(research, "propose", side_effect=lambda *args: {
            **research.proposal_template(*args), "strategy": "S999",
        }):
            trace = research.run(self.root, cfg)
        self.assertEqual(trace[-1]["output"]["stop"], "proposal_strategy_rejected")
        self.assertFalse((self.root / "experiments.sqlite").exists())

    def test_configuration_transitions_ownership_and_tampered_checkpoint(self):
        for config in ({"max_cycles": True}, {"cost_budget": 1}, {"routes": ["bad"] * 7},
                       {"required_evidence": ["holdout"]}, {"lookbacks": [999]}, {"external_url": "https://invalid"}):
            with self.assertRaises((ValueError, TypeError)):
                research.configuration(config)
        cfg = research.configuration({"experiment_budget": 0})
        with research.session_owner(self.root), self.assertRaises(sqlite3.OperationalError):
            research.run(self.root, cfg)
        with self.assertRaisesRegex(ValueError, "invalid stage transition"):
            research.append(None, [], self.root.name, cfg, "experiment", 0, {}, started="", seconds=0)
        trace = research.run(self.root, cfg)
        self.assertEqual(trace[-1]["output"]["stop"], "experiment_budget_exhausted")
        with closing(sqlite3.connect(self.root / "orchestrator.sqlite")) as db, db:
            db.execute("UPDATE checkpoints SET payload='{}' WHERE sequence=1")
        with self.assertRaisesRegex(ValueError, "checkpoint integrity"):
            research.run(self.root, cfg)

    def test_resume_is_explicit_and_limited_to_interruption(self):
        with JobsContext(self.root) as jobs:
            spec = {"kind": "orchestrator", "dataset": "strategy-lab-v1", "strategy": "S3",
                    "engine": "stdlib-reference", "session": {"max_cycles": 1}}
            with patch.object(jobs._executor, "submit"):
                job, _ = jobs.submit(spec)
                jobs.db("UPDATE jobs SET state='running' WHERE id=?", (job["id"],))
        with JobsContext(self.root) as jobs:
            self.assertEqual(jobs.get(job["id"])["error"], "interrupted_by_restart")
            self.assertEqual(jobs.resume(job["id"])["id"], job["id"])
            final = poll(lambda: jobs.get(job["id"]), lambda r: r["state"] not in ("queued", "running"))
            self.assertEqual(final["state"], "completed")


class JobsContext:
    def __init__(self, root):
        self.jobs = Jobs(root)

    def __enter__(self):
        return self.jobs

    def __exit__(self, *_):
        self.jobs.close()


class TerminalTests(unittest.TestCase):
    def test_authenticated_orchestrator_api(self):
        with tempfile.TemporaryDirectory() as temp, live(Path(temp)) as (origin, token):
            client = Client(origin)
            self.assertEqual(client.call("/orchestrator", {})[0], 401)
            client.login(token)
            self.assertEqual(client.call("/orchestrator", {"cost_budget": 1})[0], 409)
            self.assertEqual(client.call("/orchestrator", {"max_cycles": 1},
                                         headers={"Origin": "https://unapproved.invalid"})[0], 403)
            code, job = client.call("/orchestrator", {"max_cycles": 1})
            self.assertEqual(code, 202)
            path = "/orchestrator/" + job["id"]
            data = poll(lambda: client.call(path)[1], lambda r: r["job"]["state"] not in ("queued", "running"))
            self.assertEqual(data["trace"][-1]["output"]["completed_cycles"], 1)
            self.assertEqual(client.call(path + "/resume", {})[0], 409)

    def test_browser_completed_and_safely_stopped(self):
        from importlib.util import find_spec

        bundle, license_path = os.getenv("AQ_LIGHTWEIGHT_BUNDLE"), os.getenv("AQ_LIGHTWEIGHT_LICENSE")
        if not (bundle and license_path and find_spec("playwright")):
            if os.getenv("AQ_REQUIRE_BROWSER") == "1":
                self.fail("Playwright and chart assets required")
            self.skipTest("Playwright and chart assets required")
        from playwright.sync_api import expect, sync_playwright

        options = {"channel": os.environ["AQ_PLAYWRIGHT_CHANNEL"]} if os.getenv("AQ_PLAYWRIGHT_CHANNEL") else {}
        with tempfile.TemporaryDirectory() as temp, live(Path(temp), ("--bundle", bundle, "--license", license_path)) as (
            origin, token
        ), sync_playwright() as playwright, playwright.chromium.launch(**options) as browser:
            page = browser.new_page(viewport={"width": 1440, "height": 1000})
            errors = []
            page.on("pageerror", lambda error: errors.append(str(error)))
            page.goto(origin + "/#" + token)
            page.get_by_role("link", name="Research Orchestrator", exact=True).click()
            launch = page.get_by_role("button", name="Start synthetic session")
            launch.click()
            expect(page.get_by_text("maximum_cycle_count", exact=True)).to_be_visible(timeout=20000)
            expect(page.get_by_role("heading", name="Verified strategy comparisons")).to_be_visible()
            expect(page.locator(".chart canvas").first).to_be_visible()
            self.capture(page, "completed")
            page.get_by_label("Required evidence").select_option("macro")
            launch.click()
            expect(page.get_by_text("required_evidence_unavailable", exact=True).first).to_be_visible(timeout=12000)
            self.capture(page, "stopped")
            self.assertEqual(errors, [])

    def capture(self, page, tag):
        folder = os.getenv("AQ_ORCHESTRATOR_SCREENSHOTS")
        for label, width, height in (("desktop", 1440, 1000), ("mobile", 390, 844)):
            page.set_viewport_size({"width": width, "height": height})
            self.assertTrue(page.evaluate("document.documentElement.scrollWidth <= innerWidth"))
            if folder:
                path = Path(folder)
                path.mkdir(parents=True, exist_ok=True)
                page.screenshot(path=path / f"orchestrator-{tag}-{label}.png", full_page=True)
        page.set_viewport_size({"width": 1440, "height": 1000})
