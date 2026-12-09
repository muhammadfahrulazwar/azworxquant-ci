"""Aligned evidence, profile-routed proposals and cross-session recovery."""
from contextlib import closing
from dataclasses import asdict
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from azworxquant.v6 import orchestrator as research, research_evidence as evidence
from azworxquant.v6.ledger import encode
from azworxquant.v6.terminal_jobs import Jobs
from test_v6_mission18 import Client, live, poll


ALIGNED = {"dataset": evidence.DATASET, "max_cycles": 1,
           "enabled_evidence": ["market", "structure", "macro", "forecast", "chronos", "memory"]}
CHART_ARGS = (
    ("--bundle", os.getenv("AQ_LIGHTWEIGHT_BUNDLE"), "--license", os.getenv("AQ_LIGHTWEIGHT_LICENSE"))
    if os.getenv("AQ_LIGHTWEIGHT_BUNDLE") and os.getenv("AQ_LIGHTWEIGHT_LICENSE") else ()
)


def capture_trace(name, trace, job=None):
    folder = os.getenv("AQ_M22_TRACES")
    if folder:
        root = Path(folder)
        root.mkdir(parents=True, exist_ok=True)
        (root / (name + ".json")).write_text(encode({"job": job, "trace": trace}) + "\n", encoding="utf-8")


def artifact(trace, stage):
    return next(row["output"] for row in trace if row["stage"] == stage)


def settings(root, index=0, unsafe=False):
    source = Path(__file__).resolve().parents[1] / "configs" / "research_gateway.mock.json"
    provider, mock = root / "provider.json", root / "mock.json"
    provider.write_bytes(source.read_bytes())
    mock.write_text(json.dumps({"candidate_index": index, "unsafe": unsafe}), encoding="utf-8")
    return {"provider": provider, "mock": mock}


def checkpoints(workspace, job):
    with closing(sqlite3.connect(workspace / job["id"] / "orchestrator.sqlite")) as db:
        return research.read_trace(db, job["id"], research.configuration(job["spec"]["session"]))


def start(jobs, **settings):
    spec = {"kind": "orchestrator", "dataset": evidence.DATASET, "strategy": "S3",
            "engine": "stdlib-reference", "session": {**ALIGNED, **settings}}
    job, _ = jobs.submit(spec)
    result = poll(lambda: jobs.get(job["id"]), lambda row: row["state"] not in ("queued", "running"))
    if result["state"] != "completed":
        raise AssertionError(result)
    return result, checkpoints(jobs.root, result)


class EvidenceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def test_macro_revisions_delays_missing_stale_and_cutoff(self):
        identity = evidence.Identity("test", evidence.FINGERPRINT, "cfg", "market", "2026-01-12T15:00:00+00:00")
        early = evidence.verify(identity, evidence.macro_report(identity, "2026-01-12T14:08:00+00:00"))
        middle = evidence.verify(identity, evidence.macro_report(identity, "2026-01-12T14:30:00+00:00"))
        final = evidence.verify(identity, evidence.macro_report(identity))
        self.assertIn("DGS2", early["missing"])
        self.assertEqual(middle["observations"]["DGS2"]["actual"], "3.71")
        self.assertTrue(middle["observations"]["DGS2"]["delayed"])
        self.assertEqual(final["observations"]["DGS2"]["actual"], "3.72")
        self.assertIn("DFII10", final["stale"])
        self.assertIn("CPIAUCSL", final["missing"])
        final["observations"]["DGS2"]["availability"] = "2026-01-12T16:00:00+00:00"
        resealed = evidence.envelope(identity, "macro", final, observed_at=identity.cutoff, available_at=identity.cutoff)
        with self.assertRaisesRegex(ValueError, "future macro"):
            evidence.verify(identity, resealed)
        with self.assertRaisesRegex(ValueError, "cutoff"):
            evidence.macro_report(identity, "2026-01-12T16:00:00+00:00")

    def test_contract_rejects_future_wrong_dataset_config_and_partition(self):
        cutoff = "2026-01-12T15:00:00+00:00"
        identity = evidence.Identity("test", evidence.FINGERPRINT, "cfg", "market", cutoff)
        payload = {"score": 2}
        aligned = evidence.envelope(identity, "example", payload, observed_at=cutoff, available_at=cutoff)
        self.assertEqual(evidence.verify(identity, aligned), payload)
        future = evidence.envelope(identity, "example", payload, observed_at=cutoff,
                                   available_at="2026-01-12T15:01:00+00:00")
        with self.assertRaises(ValueError):
            evidence.verify(identity, future)
        for mismatch in ({"partition": "holdout"}, {"dataset_sha256": "other"}, {"configuration_sha256": "other"}):
            other = evidence.Identity(**{**asdict(identity), **mismatch})
            with self.assertRaises(ValueError):
                evidence.verify(other, aligned)

    def test_profile_responses_change_selection_and_invalid_never_runs(self):
        sources = settings(self.root)
        cfg = research.configuration({**ALIGNED, "mode": "configured-mock"})
        selection = []
        for index in (0, 1):
            root = self.root / str(index)
            root.mkdir()
            sources["mock"].write_text(encode({"candidate_index": index}))
            trace = research.run(root, cfg, sources=sources)
            self.assertEqual(trace[-1]["output"]["completed_cycles"], 1)
            selection.append(artifact(trace, "proposal")["parameters"])
            capture_trace(f"mock-candidate-{index}", trace)
            council = artifact(trace, "council")
            self.assertEqual(len(council["opinions"]), 7)
            self.assertEqual(len({row["provider"] for row in council["attempts"]}), 2)
            self.assertTrue(all(row["returned_model"].endswith("-mock") for row in council["attempts"]))
        self.assertNotEqual(*selection)
        bad = self.root / "bad"
        bad.mkdir()
        sources["mock"].write_text(encode({"candidate_index": 0, "unsafe": True}))
        trace = research.run(bad, cfg, sources=sources)
        capture_trace("unsafe-proposal", trace)
        self.assertEqual(trace[-1]["output"]["stop"], "response_invalid_schema")
        self.assertFalse((bad / "experiments.sqlite").exists())

    def test_gateway_uses_real_loopback_mock_http_endpoint(self):
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        import threading

        from azworxquant.v6.ai_gateway import http_transport
        from azworxquant.v6.research_intelligence import profile_binding, scripted_transport

        sources = settings(self.root, index=1)
        profile = next(iter(profile_binding(sources["provider"]).providers.values()))
        respond = scripted_transport(sources["mock"])
        received = []

        class Endpoint(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                received.append((self.path, json.loads(body)))
                response = respond(profile, self.path, "", body)
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(response)))
                self.end_headers()
                self.wfile.write(response)

        with ThreadingHTTPServer(("127.0.0.1", 0), Endpoint) as server:
            worker = threading.Thread(target=server.serve_forever, daemon=True)
            worker.start()
            try:
                config = json.loads(sources["provider"].read_bytes())
                config["providers"] = [config["providers"][0]]
                config["providers"][0]["execution"] = "local"
                config["providers"][0]["non_loopback_approved"] = False
                config["providers"][0]["api_base_url"] = f"http://127.0.0.1:{server.server_port}/v1"
                config["routes"] = {role: [{"provider": profile.id}] for role in config["routes"]}
                sources["provider"].write_text(encode(config))
                cfg = research.configuration({**ALIGNED, "mode": "configured-mock"})
                with patch("azworxquant.v6.research_intelligence.scripted_transport", return_value=http_transport):
                    trace = research.run(self.root, cfg, sources=sources)
            finally:
                server.shutdown()
                worker.join(timeout=3)
        self.assertEqual(trace[-1]["output"]["completed_cycles"], 1)
        self.assertEqual(len(received), 7)
        self.assertTrue(all(path == "/v1/chat/completions" for path, _ in received))
        contexts = [json.loads(req["messages"][1]["content"]) for _, req in received]
        self.assertEqual(contexts[0]["observations"]["DGS2"], "3.72")
        self.assertNotIn("observations", contexts[1])
        capture_trace("mock-loopback-http", trace)

    def test_configured_budget_stops_before_next_attempt(self):
        sources = settings(self.root)
        cfg = research.configuration({**ALIGNED, "mode": "configured-mock", "request_budget": 2})
        trace = research.run(self.root, cfg, sources=sources)
        self.assertEqual(trace[-1]["output"]["stop"], "request_budget_exhausted")
        capture_trace("budget-stop", trace)
        self.assertEqual(len(artifact(trace, "council")["attempts"]), 2)

    def test_cross_session_reuse_deduplicates_and_rejects_incompatible_or_tampered(self):
        jobs = Jobs(self.root / "jobs")
        self.addCleanup(jobs.close)
        first, previous = start(jobs)
        duplicate, _ = start(jobs)
        self.assertTrue(artifact(previous, "reflection")["failure"])
        second, trace = start(jobs, memory_sessions=[first["id"], duplicate["id"]])
        capture_trace("memory-source", previous, first)
        capture_trace("memory-reuse", trace, second)
        reuse, = artifact(trace, "council")["reused_memory"]
        self.assertEqual(reuse["source_session"], first["id"])
        self.assertNotEqual(artifact(previous, "proposal")["parameters"], artifact(trace, "proposal")["parameters"])
        self.assertNotIn("validation", encode(reuse))
        incompatible_job, incompatible = start(jobs, memory_sessions=[first["id"]], lookbacks=[3])
        capture_trace("incompatible-memory", incompatible, incompatible_job)
        self.assertEqual(incompatible[-1]["output"]["stop"], "integrity_validation_failed")
        with closing(sqlite3.connect(jobs.root / first["id"] / "memory.sqlite")) as db, db:
            db.execute("UPDATE episodes SET payload='{}'")
        tampered_job, tampered = start(jobs, memory_sessions=[first["id"]])
        capture_trace("tampered-memory", tampered, tampered_job)
        self.assertEqual(tampered[-1]["output"]["stop"], "integrity_validation_failed")
        self.assertFalse(any(row["stage"] == "experiment" for row in tampered))

    def test_missing_chronos_stops(self):
        cfg = research.configuration({**ALIGNED, "required_evidence": ["chronos"]})
        trace = research.run(self.root, cfg)
        capture_trace("missing-chronos", trace)
        self.assertEqual(trace[-1]["output"]["stop"], "required_evidence_unavailable")
        self.assertFalse(artifact(trace, "forecast")["payload"]["chronos"]["available"])

    def test_aligned_checkpoint_after_replay_resumes_from_verified_cache(self):
        cfg = research.configuration(ALIGNED)
        append = research.append

        class Interrupted(Exception):
            pass

        def stop_before_checkpoint(*args, **kwargs):
            if args[4] == "experiment":
                raise Interrupted
            return append(*args, **kwargs)

        with patch.object(research, "append", stop_before_checkpoint), self.assertRaises(Interrupted):
            research.run(self.root, cfg)
        with patch.object(research.lab, "execute", side_effect=AssertionError("unexpected replay")):
            trace = research.run(self.root, cfg)
        event = next(row for row in trace if row["stage"] == "experiment")
        capture_trace("checkpoint-recovery", trace)
        self.assertEqual(event["mode"], "cached")
        self.assertEqual(trace[-1]["output"]["completed_cycles"], 1)

    def test_cancel_between_aligned_stages(self):
        cfg = research.configuration(ALIGNED)
        request = self.root / "cancel.request"

        def cancel(row):
            if row["stage"] == "macro":
                request.touch()

        trace = research.run(self.root, cfg, cancelled=request.exists, after_checkpoint=cancel)
        capture_trace("cancelled", trace)
        self.assertEqual(trace[-1]["output"]["stop"], "operator_cancelled")
        self.assertFalse((self.root / "experiments.sqlite").exists())

    def test_future_forecast_resolution_is_rejected_even_if_resealed(self):
        chronos_path = os.getenv("AQ_M22_CHRONOS")
        if not chronos_path:
            self.skipTest("locally verified Chronos evidence artifact unavailable")
        stored = json.loads(Path(chronos_path).read_bytes())
        _, sessions = research.lab.fixture()
        market = research.prepare_market(sessions[0])
        self.assertTrue(evidence.chronos_report(Path(chronos_path), market)["available"])
        stored["payload"]["rows"][0]["resolved_at"] = "2027-01-01T00:00:00+00:00"
        stored["sha256"] = research.lab.digest(stored["payload"])
        changed = self.root / "forecast.json"
        changed.write_text(encode(stored))
        with self.assertRaisesRegex(ValueError, "future Chronos"):
            evidence.chronos_report(changed, market)


class BrowserTests(unittest.TestCase):
    def test_terminal_runs_aligned_research_and_reuses_verified_memory(self):
        from importlib.util import find_spec

        if not (CHART_ARGS and find_spec("playwright")):
            if os.getenv("AQ_REQUIRE_BROWSER") == "1":
                self.fail("Playwright and verified chart assets required")
            self.skipTest("Playwright and verified chart assets required")
        from playwright.sync_api import expect, sync_playwright

        with tempfile.TemporaryDirectory() as tmp, sync_playwright() as playwright:
            root = Path(tmp)
            paths = settings(root)
            chronos = os.getenv("AQ_M22_CHRONOS")
            extra = (*CHART_ARGS, "--provider-config", paths["provider"], "--research-mock", paths["mock"])
            if chronos:
                extra += ("--research-chronos", chronos)
            options = {"channel": os.environ["AQ_PLAYWRIGHT_CHANNEL"]} if os.getenv("AQ_PLAYWRIGHT_CHANNEL") else {}
            with live(root, extra) as (origin, token), playwright.chromium.launch(**options) as browser:
                client = Client(origin)
                self.assertEqual(client.call("/orchestrator", ALIGNED)[0], 401)
                page = browser.new_page(viewport={"width": 1440, "height": 1000})
                errors = []
                page.on("pageerror", lambda err: errors.append(str(err)))
                page.goto(origin + "/#" + token)
                security_route = []
                page.route("**/api/v1/security", lambda route: security_route.append(route))
                with page.expect_request("**/api/v1/security"):
                    page.get_by_role("link", name="Research Orchestrator", exact=True).click()
                launch = page.get_by_role("button", name="Start synthetic session")
                expect(launch).to_be_disabled()
                security_route.pop().continue_()
                page.unroute("**/api/v1/security")
                page.get_by_label("Evidence dataset").select_option(evidence.DATASET)
                page.get_by_label("Maximum cycles").fill("1")
                launch.click()
                expect(page.get_by_role("heading", name="Research memory")).to_be_visible(timeout=18000)
                pick = page.get_by_label("Reuse verified source session")
                expect(pick.locator("option")).to_have_count(2)
                pick.select_option(index=1)
                page.get_by_label("Council mode").select_option("configured-mock")
                launch.click()
                expect(page.get_by_role("heading", name="Reused development memory")).to_be_visible(timeout=18000)
                expect(page.get_by_role("heading", name="Verified strategy comparisons")).to_be_visible()
                expect(page.get_by_text("DGS2", exact=True)).to_be_visible()
                expect(page.get_by_text("Chronos-Bolt Tiny", exact=True)).to_be_visible()
                expect(page.locator(".chart canvas").first).to_be_visible()
                for tag, width, height in (("desktop", 1440, 1000), ("mobile", 390, 844)):
                    page.set_viewport_size({"width": width, "height": height})
                    self.assertTrue(page.evaluate("document.documentElement.scrollWidth <= innerWidth"))
                    if folder := os.getenv("AQ_M22_SCREENSHOTS"):
                        path = Path(folder)
                        path.mkdir(parents=True, exist_ok=True)
                        page.screenshot(path=path / f"aligned-{tag}.png", full_page=True)
                source = root / "jobs"
                with closing(sqlite3.connect(source / "jobs.sqlite")) as db:
                    job, = db.execute("SELECT id FROM jobs ORDER BY created DESC LIMIT 1").fetchone()
                session_root = source / job
                data = research.configuration(json.loads((session_root / "config.json").read_bytes())["session"])
                with closing(sqlite3.connect(session_root / "orchestrator.sqlite")) as db:
                    trace = research.read_trace(db, job, data)
                capture_trace("browser-completed", trace)
                self.assertEqual(errors, [])
