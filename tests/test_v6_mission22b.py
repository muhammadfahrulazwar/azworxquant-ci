import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from secrets import token_urlsafe
import sqlite3
from pathlib import Path
import tempfile
import threading
import unittest

from azworxquant.v6 import orchestrator
from azworxquant.v6 import research_evidence as aligned
from azworxquant.v6.ai_gateway import AttemptError
from azworxquant.v6.research_intelligence import external_profile_binding
from azworxquant.v6.terminal_broker import TerminalBroker
from azworxquant.v6.terminal_jobs import Jobs, JobError
from test_v6_mission18 import require_terminal


def _write_gateway_config(path: Path, *, mode="free-only", tier="free", paid_price=0, port=None, registry_limits=None, provider_limits=None):
    pricing = {"tier": tier}
    if tier == "paid":
        pricing.update({"fixed_nano_usd": paid_price, "max_nano_usd_per_token": 10})
    elif tier == "subscription":
        pricing["subscription_requests"] = 10
    cfg = {
        "schema_version": 2,
        "mode": mode,
        "limits": registry_limits or {"requests": 20, "tokens": 50000, "spend_nano_usd": 1000000},
        "providers": [
            {
                "id": "mock-a",
                "display_name": "Mock A",
                "enabled": True,
                "protocol": "openai-compatible",
                "capabilities": ["chat", "structured_output"],
                "api_base_url": f"http://127.0.0.1:{port}/v1" if port else "https://api.example.invalid/v1",
                "api_key_env_var": "AQ_TEST_API_KEY",
                "default_model": "test-model",
                "non_loopback_approved": port is None,
                "execution": "local" if port else "remote",
                "limits": provider_limits or {"requests": 20, "tokens": 50000, "spend_nano_usd": 1000000},
                "models": {"test-model": pricing},
            }
        ],
        "routes": {
            role: [{"provider": "mock-a", "model": "test-model"}]
            for role in orchestrator.ROLES
        },
    }
    path.write_text(json.dumps(cfg), encoding="utf-8")
    return path


def _fake_external_transport(*, malformed=False, unsafe_candidate=False, returned_model=None):
    def exchange(_profile, _path, _secret, body):
        req = json.loads(body)
        role = req["messages"][0]["content"].split("Role: ")[1].split(".")[0]
        scoped = json.loads(req["messages"][1]["content"])
        if malformed and role == "ChallengerProposer":
            content = "not-valid-json"
        else:
            payload = {"limits_mutable": False, "summary": f"{role} external review."}
            if role == "ChallengerProposer":
                candidates = list(scoped["candidate_grid"])
                payload = {
                    "candidate_id": "c999" if unsafe_candidate else candidates[min(1, len(candidates) - 1)],
                    "evidence_ids": list(scoped["evidence"])[:1],
                    "reasoning": "Test whether an alternative lookback changes synthetic dip timing.",
                }
            content = json.dumps(payload)
        return json.dumps({
            "id": "chatcmpl-test",
            "model": returned_model or req["model"],
            "choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": content}}],
            "usage": {"prompt_tokens": 50, "completion_tokens": 50, "total_tokens": 100},
        }).encode("utf-8")

    return exchange


@contextmanager
def _loopback_provider():
    requests = []
    state = {"unsafe": False, "status": 200}

    class Provider(BaseHTTPRequestHandler):
        def do_POST(self):
            raw = self.rfile.read(int(self.headers["Content-Length"]))
            requests.append((self.path, self.headers["Authorization"] == "Bearer sk-secret-123", raw))
            exchange = _fake_external_transport(unsafe_candidate=state["unsafe"],
                                                returned_model=state.get("returned_model"))
            response = exchange(None, None, None, raw)
            self.send_response(state["status"])
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(response)))
            self.end_headers()
            self.wfile.write(response)

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Provider) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield server.server_port, requests, state
        finally:
            server.shutdown()
            thread.join()


class Mission22BTests(unittest.TestCase):
    def test_external_disabled_by_default(self):
        cfg = orchestrator.SessionConfig()
        self.assertFalse(cfg.external_authorized)
        self.assertFalse(cfg.paid_authorized)
        with self.assertRaises(ValueError):
            orchestrator.configuration({"mode": "configured-external"})
        external = {"mode": "configured-external", "external_authorized": True, "dataset": aligned.DATASET}
        self.assertEqual(orchestrator.configuration({**external, "wall_seconds": 120}).wall_seconds, 120)
        with self.assertRaises(ValueError):
            orchestrator.configuration({**external, "wall_seconds": 121})
        with self.assertRaises(ValueError):
            orchestrator.configuration({"wall_seconds": 31})

    def test_jobs_reject_external_without_broker_or_auth(self):
        with tempfile.TemporaryDirectory() as tmp:
            jobs = Jobs(Path(tmp))
            try:
                spec = {
                    "kind": "orchestrator",
                    "dataset": aligned.DATASET,
                    "strategy": "S3",
                    "engine": "stdlib-reference",
                    "session": {"mode": "configured-external", "dataset": aligned.DATASET, "external_authorized": True},
                }
                with self.assertRaises(JobError):
                    jobs.submit(spec)
            finally:
                jobs.close()

    def test_gateway_pricing_and_paid_authorization_guards(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            unknown_cfg = _write_gateway_config(root / "unknown.json", mode="free-only", tier="unknown")
            with self.assertRaises(ValueError):
                external_profile_binding(unknown_cfg)

            paid_cfg = _write_gateway_config(root / "paid.json", mode="budget-controlled", tier="paid", paid_price=100)
            with self.assertRaises(ValueError):
                external_profile_binding(paid_cfg, paid_authorized=False)

            bound = external_profile_binding(paid_cfg, paid_authorized=True)
            self.assertEqual(bound.mode, "budget-controlled")

    def test_configured_external_council_end_to_end_and_failures(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            provider_cfg = _write_gateway_config(root / "provider.json")
            cfg = orchestrator.configuration({
                "dataset": aligned.DATASET,
                "mode": "configured-external",
                "external_authorized": True,
                "enabled_evidence": ("market", "structure"),
                "max_cycles": 1,
                "experiment_budget": 1,
                "request_budget": 7,
                "token_budget": 16384,
            })
            run_dir = root / "run_ok"
            run_dir.mkdir()
            trace = orchestrator.run(
                run_dir,
                cfg,
                sources={
                    "provider": provider_cfg,
                    "transport": _fake_external_transport(),
                    "broker_managed": True,
                },
            )
            council = next(r for r in trace if r["stage"] == "council")
            self.assertEqual(council["output"]["mode"], "external-mock")
            proposal = next(r for r in trace if r["stage"] == "proposal")
            self.assertEqual(proposal["output"]["proposal_source"], "external-mock")

            # Budget exhaustion
            cfg_short = orchestrator.configuration({
                "dataset": aligned.DATASET,
                "mode": "configured-external",
                "external_authorized": True,
                "enabled_evidence": ("market", "structure"),
                "max_cycles": 1,
                "request_budget": 2,
            })
            run_short = root / "run_short"
            run_short.mkdir()
            trace_short = orchestrator.run(
                run_short,
                cfg_short,
                sources={
                    "provider": provider_cfg,
                    "transport": _fake_external_transport(),
                    "broker_managed": True,
                },
            )
            terminal_short = next(r for r in trace_short if r["stage"] == "terminal")
            self.assertEqual(terminal_short["output"]["stop"], "request_budget_exhausted")

            # Unsafe candidate rejected
            run_unsafe = root / "run_unsafe"
            run_unsafe.mkdir()
            trace_unsafe = orchestrator.run(
                run_unsafe,
                cfg,
                sources={
                    "provider": provider_cfg,
                    "transport": _fake_external_transport(unsafe_candidate=True),
                    "broker_managed": True,
                },
            )
            terminal_unsafe = next(r for r in trace_unsafe if r["stage"] == "terminal")
            self.assertEqual(terminal_unsafe["output"]["stop"], "response_invalid_schema")

    def test_supervisor_rejects_independently_exhausted_budgets(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            body = b'{"model":"test-model","max_tokens":10,"messages":[{"role":"system","content":"a"},{"role":"user","content":"b"}]}'
            tokens = len(body) + 64 + 10
            spec = {"mode": "configured-external", "external_authorized": True, "request_budget": 7,
                    "provider_request_budget": 7, "token_budget": 50000, "cost_budget": 1000000,
                    "paid_authorized": True}
            limits = {"requests": 20, "tokens": 50000, "spend_nano_usd": 1000000}
            for index, (registry_limits, provider_limits, session_caps, reason) in enumerate((
                ({"requests": 0}, {}, {}, "request_budget_exhausted"),
                ({}, {"requests": 0}, {}, "provider_request_budget_exhausted"),
                ({}, {"tokens": tokens - 1}, {}, "token_budget_exhausted"),
                ({"tokens": tokens - 1}, {}, {}, "token_budget_exhausted"),
                ({}, {}, {"token_budget": tokens - 1}, "token_budget_exhausted"),
                ({"spend_nano_usd": 100 + 10 * tokens - 1}, {}, {}, "cost_budget_exhausted"),
                ({}, {"spend_nano_usd": 100 + 10 * tokens - 1}, {}, "cost_budget_exhausted"),
                ({}, {}, {"cost_budget": 100 + 10 * tokens - 1}, "cost_budget_exhausted"),
            )):
                with self.subTest(reason=reason, registry=registry_limits, provider=provider_limits,
                                  session=session_caps):
                    path = _write_gateway_config(
                        root / f"limits-{index}.json", mode="budget-controlled", tier="paid", paid_price=100,
                        registry_limits=limits | registry_limits, provider_limits=limits | provider_limits,
                    )
                    broker = TerminalBroker(path, {"mock-a": "fixture-secret"}, paid_authorized=True,
                                            transport=lambda *_: self.fail("transport called without reservation"))
                    profile = broker.registry.providers["mock-a"]
                    with self.assertRaisesRegex(AttemptError, "^" + reason + "$"):
                        broker(profile.id, profile.chat_path, body, session_cfg=spec | session_caps,
                               work=root / str(index), cycle=1)

    def test_supervisor_atomic_reservation_survives_failure_and_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = _write_gateway_config(root / "subscription.json", mode="subscription-allowed",
                                         tier="subscription")
            configured = json.loads(path.read_bytes())
            configured["providers"][0]["models"]["test-model"]["subscription_requests"] = 1
            path.write_text(json.dumps(configured), encoding="utf-8")
            calls = []
            spec = {"mode": "configured-external", "external_authorized": True, "request_budget": 7,
                    "provider_request_budget": 7, "token_budget": 50000, "cost_budget": 0}
            body = b'{"model":"test-model","max_tokens":10,"messages":[{"role":"system","content":"a"},{"role":"user","content":"b"}]}'

            def fail_after_reservation(*_):
                with closing(sqlite3.connect(root / "jobs.sqlite")) as db:
                    self.assertEqual(db.execute("SELECT count(*) FROM broker_reservations").fetchone(), (1,))
                calls.append(True)
                raise AttemptError("timeout")

            def attempt(job, mode_path=path):
                broker = TerminalBroker(mode_path, {"mock-a": "fixture-secret"}, transport=fail_after_reservation)
                profile = broker.registry.providers["mock-a"]
                try:
                    broker(profile.id, profile.chat_path, body, session_cfg=spec, work=root / job, cycle=1)
                except AttemptError as exc:
                    return str(exc)
                self.fail("unexpected response")

            with ThreadPoolExecutor(max_workers=2) as pool:
                self.assertCountEqual(list(pool.map(attempt, ["job", "job"])), ["timeout", "broker_duplicate_request"])
            self.assertEqual(attempt("job"), "broker_duplicate_request")
            self.assertEqual(attempt("other-job"), "subscription_exhausted")
            self.assertEqual(len(calls), 1)
            configured["mode"] = "free-only"
            path.write_text(json.dumps(configured), encoding="utf-8")
            self.assertEqual(attempt("new-job"), "subscription_usage_blocked")
            self.assertEqual(len(calls), 1)

    def test_terminal_secret_endpoint_and_security_status(self):
        require_terminal()
        import http.cookiejar
        import socket
        import urllib.error
        import urllib.request
        import uvicorn
        from azworxquant.v6.terminal import create_app

        def _free_port():
            with socket.socket() as s:
                s.bind(("127.0.0.1", 0))
                return s.getsockname()[1]

        def _req(opener, url, origin, method="GET", payload=None):
            data = json.dumps(payload).encode("utf-8") if payload is not None else None
            headers = {"Origin": origin, "X-AQ-Local": "1"}
            if data is not None:
                headers["Content-Type"] = "application/json"
            req = urllib.request.Request(url, data=data, headers=headers, method=method)
            try:
                with opener.open(req, timeout=5) as resp:
                    return resp.status, json.loads(resp.read().decode("utf-8"))
            except urllib.error.HTTPError as exc:
                return exc.code, json.loads(exc.read().decode("utf-8"))

        with tempfile.TemporaryDirectory() as tmp, _loopback_provider() as (provider_port, received, provider_state):
            root = Path(tmp)
            provider_cfg = _write_gateway_config(root / "provider.json", port=provider_port)

            for ext_auth, expected_mode, expected_secret_status in (
                (False, "offline-only", 403),
                (True, "authorized-external-broker", 200),
            ):
                port = _free_port()
                origin = f"http://127.0.0.1:{port}"
                token = f"tok-{ext_auth}-01234567890123456789"
                app = create_app(
                    root / f"ws_{ext_auth}",
                    port=port,
                    bootstrap_token=token,
                    provider_config=provider_cfg,
                    external_authorized=ext_auth,
                )
                server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
                thread = threading.Thread(target=server.run, daemon=True)
                thread.start()
                try:
                    for _ in range(50):
                        if server.started:
                            break
                        threading.Event().wait(0.05)
                    opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
                    login_status, _ = _req(opener, f"{origin}/api/v1/session", origin, method="POST", payload={"token": token})
                    self.assertEqual(login_status, 200)
                    status, sec = _req(opener, f"{origin}/api/v1/security", origin)
                    self.assertEqual(status, 200)
                    self.assertEqual(sec["data"]["provider_inference"], expected_mode)
                    status, resp = _req(
                        opener,
                        f"{origin}/api/v1/providers/secret",
                        origin,
                        method="POST",
                        payload={"provider_id": "mock-a", "secret": "sk-secret-123"},
                    )
                    self.assertEqual(status, expected_secret_status)
                    self.assertNotIn("sk-secret-123", json.dumps(resp))
                    if not ext_auth:
                        continue
                    for unsafe, provider_status, expected_stop, expected_attempts in (
                        (False, 200, None, 7),
                        (True, 200, "response_invalid_schema", 5),
                        (False, 401, "authentication_failed", 1),
                    ):
                        provider_state.update(unsafe=unsafe, status=provider_status)
                        received.clear()
                        submit_status, job = _req(
                            opener,
                            f"{origin}/api/v1/orchestrator",
                            origin,
                            method="POST",
                            payload={
                                "dataset": aligned.DATASET,
                                "mode": "configured-external",
                                "external_authorized": True,
                                "enabled_evidence": ["market", "structure"],
                                "max_cycles": 1,
                                "experiment_budget": 1,
                                "request_budget": 7,
                                "token_budget": 16384,
                                "cost_budget": 0,
                            },
                        )
                        self.assertEqual(submit_status, 202)
                        job_id = job["id"]
                        for _ in range(120):
                            _, trace_resp = _req(opener, f"{origin}/api/v1/orchestrator/{job_id}", origin)
                            if trace_resp["job"]["state"] in ("completed", "failed", "cancelled"):
                                break
                            threading.Event().wait(0.1)
                        self.assertEqual(trace_resp["job"]["state"], "completed", trace_resp["job"]["error"])
                        trace = {row["stage"]: row["output"] for row in trace_resp["trace"]}
                        self.assertIn("council", trace, trace.get("terminal"))
                        council = trace["council"]
                        self.assertEqual(council["mode"], "external-mock")
                        self.assertEqual(council["stop"], expected_stop, trace["terminal"])
                        self.assertEqual(len(received), expected_attempts)
                        if provider_status == 200:
                            self.assertEqual([attempt["role"] for attempt in council["attempts"]],
                                             list(orchestrator.ROLES[:expected_attempts]))
                        self.assertTrue(all(path == "/v1/chat/completions" and auth for path, auth, _ in received))
                        with closing(sqlite3.connect(root / "ws_True" / "jobs.sqlite")) as db:
                            charges = db.execute(
                                "SELECT tokens FROM broker_reservations WHERE job_id=? ORDER BY rowid", (job_id,)
                            ).fetchall()
                        self.assertEqual(charges, [(len(raw) + 64 + json.loads(raw)["max_tokens"],)
                                                   for _, _, raw in received])
                        _, logs = _req(opener, f"{origin}/api/v1/jobs/{job_id}/log", origin)
                        errors = [row["detail"] for row in logs if row["stage"] == "broker-error"]
                        self.assertEqual(errors, ["authentication_failed"] if provider_status == 401 else [])
                        if expected_stop is None:
                            self.assertIn("proposal", trace, trace["terminal"])
                            proposal = trace["proposal"]
                            self.assertEqual(proposal["proposal_source"], "external-mock")
                            self.assertEqual(proposal["advisory"], council["suggestion"])
                            self.assertEqual(proposal["parameters"], council["candidates"][1])
                            self.assertEqual(proposal["selection_provenance"]["cited_evidence"], council["evidence"][:1])
                            self.assertEqual([row["role"] for row in council["opinions"]], list(orchestrator.ROLES))
                        else:
                            self.assertEqual(trace["terminal"]["stop"], expected_stop)
                            self.assertNotIn("proposal", trace)
                            if unsafe:
                                self.assertEqual(council["attempts"][-1]["proposal_validation"],
                                                 {"field": "candidate_id", "issue": "invalid_candidate"})
                        if evidence_path := os.getenv("AQ_22B_TRACE"):
                            with Path(evidence_path).open("a", encoding="utf-8") as evidence:
                                json.dump({"terminal": trace["terminal"], "broker_errors": errors,
                                           "council": council, "proposal": trace.get("proposal"),
                                           "proposal_validation": ("accepted" if "proposal" in trace else
                                               "rejected" if unsafe else "not_reached")}, evidence)
                                evidence.write("\n")
                finally:
                    server.should_exit = True
                    thread.join(timeout=5)

    def test_stage_b_smoke_launcher_offline(self):
        import http.server
        import shutil
        import subprocess

        if os.name != "nt" or not shutil.which("powershell"):
            self.skipTest("Windows PowerShell launcher test requires Windows")

        received = []

        class _SmokeHandler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path == "/v1/models":
                    resp = json.dumps({"data": [{"id": "auto"}]}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(resp)))
                    self.end_headers()
                    self.wfile.write(resp)
                    return
                self.send_response(404)
                self.end_headers()

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                raw_body = self.rfile.read(length)
                received.append((self.path, self.headers.get("Authorization"), json.loads(raw_body)))
                resp = json.dumps({
                    "id": "chatcmpl-smoke",
                    "model": "auto",
                    "choices": [{
                        "index": 0,
                        "finish_reason": "stop",
                        "message": {"role": "assistant", "content": json.dumps({"status": "ok", "synthetic": True})},
                    }],
                    "usage": {"prompt_tokens": 120, "completion_tokens": 12, "total_tokens": 132},
                }).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(resp)))
                self.end_headers()
                self.wfile.write(resp)

            def log_message(self, *_args):
                return

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _SmokeHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            port = server.server_address[1]
            secret = "sk-stage-b-offline-test-secret"
            ps_cmd = (
                "$k = [System.Security.SecureString]::new(); "
                f"foreach ($char in '{secret}'.ToCharArray()) {{ $k.AppendChar($char) }}; "
                f"& '.\\tools\\stage_b_smoke.ps1' -Endpoint 'http://127.0.0.1:{port}/v1' "
                f"-PricingConfirm 'free 0' -ApiKey $k; "
                f"Write-Output ('ENV_KEY=' + $env:AQ_STAGE_B_KEY)"
            )
            proc = subprocess.run(
                ["powershell", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-Command", ps_cmd],
                cwd=Path(__file__).resolve().parents[1],
                capture_output=True,
                stdin=subprocess.DEVNULL,
                text=True,
                timeout=30,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr + proc.stdout)
            self.assertEqual(len(received), 1)
            self.assertEqual(received[0][0], "/v1/chat/completions")
            self.assertEqual(received[0][1], f"Bearer {secret}")
            self.assertNotIn(secret, proc.stdout)
            self.assertIn("ENV_KEY=\n", proc.stdout.replace("\r\n", "\n"))
            json_start = proc.stdout.index("{")
            json_end = proc.stdout.rindex("}") + 1
            result = json.loads(proc.stdout[json_start:json_end])
            self.assertEqual(result["execution_mode"], "external-ai")
            self.assertEqual(result["returned_model"], "auto")
            self.assertEqual(result["finish_reason"], "stop")
            self.assertEqual(result["reserved_cost_nano_usd"], 0)
            self.assertIsNone(result["actual_billed_nano_usd"])
            self.assertTrue(result["structured_output_valid"])
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

    def test_provider_settings_edge_ui(self):
        from importlib.util import find_spec

        if os.name != "nt":
            self.skipTest("Microsoft Edge provider settings scenario requires Windows")
        if find_spec("playwright") is None:
            if os.getenv("AQ_REQUIRE_BROWSER") == "1":
                self.fail("pinned Playwright dependency required for Microsoft Edge")
            self.skipTest("optional Playwright dependency unavailable")
        require_terminal()

        import http.server
        import socket
        import urllib.request
        import uvicorn
        from azworxquant.v6.terminal import create_app

        from playwright.sync_api import sync_playwright

        with _loopback_provider() as (chat_port, received, _state):
            class _GatewayHandler(http.server.BaseHTTPRequestHandler):
                def do_GET(self):
                    if self.path == "/v1/models":
                        body = json.dumps({"data": [{"id": "auto"}]}).encode("utf-8")
                        self.send_response(200)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)
                        return
                    self.send_response(404)
                    self.end_headers()

                def do_POST(self):
                    length = int(self.headers.get("Content-Length", "0"))
                    raw = self.rfile.read(length)
                    req = urllib.request.Request(
                        f"http://127.0.0.1:{chat_port}{self.path}",
                        data=raw,
                        headers={"Content-Type": "application/json", "Authorization": self.headers.get("Authorization", "")},
                        method="POST",
                    )
                    with urllib.request.urlopen(req, timeout=5) as resp:
                        out = resp.read()
                        self.send_response(resp.status)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(out)))
                        self.end_headers()
                        self.wfile.write(out)

                def log_message(self, *_args):
                    return

            gw = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _GatewayHandler)
            gw_thread = threading.Thread(target=gw.serve_forever, daemon=True)
            gw_thread.start()
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                with socket.socket() as s:
                    s.bind(("127.0.0.1", 0))
                    port = s.getsockname()[1]
                origin = f"http://127.0.0.1:{port}"
                token = token_urlsafe(24)
                app = create_app(root, port=port, bootstrap_token=token)
                server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
                thread = threading.Thread(target=server.run, daemon=True)
                thread.start()
                try:
                    for _ in range(50):
                        if server.started:
                            break
                        threading.Event().wait(0.05)
                    gw_url = f"http://127.0.0.1:{gw.server_address[1]}/v1"
                    with sync_playwright() as p:
                        browser = p.chromium.launch(channel="msedge", headless=True)
                        page = browser.new_page()
                        page.goto(origin)
                        page.locator("input").first.fill(token)
                        page.locator("form button").first.click()
                        page.get_by_text("Provider Settings").click()
                        page.get_by_label("API Base URL").fill(gw_url)
                        page.get_by_label("API Key (session-only)").fill("fixture-credential-for-edge")
                        page.get_by_role("button", name="Test Connection").click()
                        page.get_by_text("Connection OK (route: auto)").wait_for(timeout=5000)
                        page.get_by_role("button", name="Save & Connect").click()
                        page.get_by_text("Gateway connected and active for AI research features (session-only).").wait_for(timeout=5000)
                        self.assertEqual(page.get_by_label("API Key (session-only)").input_value(), "")
                        page.get_by_text("Research Orchestrator").click()
                        page.get_by_label("Evidence dataset").select_option("strategy-lab-aligned-v2")
                        page.get_by_label("Council mode").select_option("configured-external")
                        page.get_by_role("button", name="Start synthetic session").click()
                        page.locator(".session-progress").get_by_text("completed").wait_for(timeout=15000)
                        browser.close()
                    saved_cfg = (root / "gateway_provider.json").read_text(encoding="utf-8")
                    self.assertNotIn("fixture-credential-for-edge", saved_cfg)
                finally:
                    server.should_exit = True
                    thread.join(timeout=5)
                    gw.shutdown()
                    gw.server_close()
                    gw_thread.join(timeout=5)

    def test_fresh_launch_save_connect_and_research_job(self):
        require_terminal()
        import http.cookiejar
        import http.server
        import socket
        import urllib.request
        import uvicorn
        from azworxquant.v6.terminal import create_app

        def _req(opener, url, origin, method="GET", payload=None):
            data = json.dumps(payload).encode("utf-8") if payload is not None else None
            headers = {"Origin": origin, "X-AQ-Local": "1"}
            if data is not None:
                headers["Content-Type"] = "application/json"
            req = urllib.request.Request(url, data=data, headers=headers, method=method)
            with opener.open(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))

        with tempfile.TemporaryDirectory() as tmp, _loopback_provider() as (gw_port, received, _state):
            class _ModelsAndChatHandler(http.server.BaseHTTPRequestHandler):
                def do_GET(self):
                    if self.path == "/v1/models":
                        body = json.dumps({"data": [{"id": "auto"}]}).encode("utf-8")
                        self.send_response(200)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)
                        return
                    self.send_response(404)
                    self.end_headers()

                def do_POST(self):
                    length = int(self.headers.get("Content-Length", "0"))
                    raw = self.rfile.read(length)
                    req = urllib.request.Request(
                        f"http://127.0.0.1:{gw_port}{self.path}",
                        data=raw,
                        headers={"Content-Type": "application/json", "Authorization": self.headers.get("Authorization", "")},
                        method="POST",
                    )
                    with urllib.request.urlopen(req, timeout=5) as resp:
                        out = resp.read()
                        self.send_response(resp.status)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(out)))
                        self.end_headers()
                        self.wfile.write(out)

                def log_message(self, *_args):
                    return

            proxy = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _ModelsAndChatHandler)
            proxy_thread = threading.Thread(target=proxy.serve_forever, daemon=True)
            proxy_thread.start()
            root = Path(tmp)
            with socket.socket() as s:
                s.bind(("127.0.0.1", 0))
                port = s.getsockname()[1]
            origin = f"http://127.0.0.1:{port}"
            token = token_urlsafe(24)
            app = create_app(root, port=port, bootstrap_token=token)
            server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
            thread = threading.Thread(target=server.run, daemon=True)
            thread.start()
            try:
                for _ in range(50):
                    if server.started:
                        break
                    threading.Event().wait(0.05)
                opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
                login_status, _ = _req(opener, f"{origin}/api/v1/session", origin, method="POST", payload={"token": token})
                self.assertEqual(login_status, 200)
                gw_url = f"http://127.0.0.1:{proxy.server_address[1]}/v1"
                conn_status, _ = _req(
                    opener,
                    f"{origin}/api/v1/providers/connect",
                    origin,
                    method="POST",
                    payload={"base_url": gw_url, "secret": "fixture-credential-for-connect", "tier": "free"},
                )
                self.assertEqual(conn_status, 200)
                self.assertEqual(app.state.jobs.research_sources.get("provider"), str((root / "gateway_provider.json").resolve()))
                submit_status, job = _req(
                    opener,
                    f"{origin}/api/v1/orchestrator",
                    origin,
                    method="POST",
                    payload={
                        "dataset": aligned.DATASET,
                        "mode": "configured-external",
                        "external_authorized": True,
                        "enabled_evidence": ["market", "structure"],
                        "max_cycles": 1,
                        "experiment_budget": 1,
                        "request_budget": 7,
                        "token_budget": 16384,
                        "cost_budget": 0,
                    },
                )
                self.assertEqual(submit_status, 202)
                for _ in range(120):
                    _, trace_resp = _req(opener, f"{origin}/api/v1/orchestrator/{job['id']}", origin)
                    if trace_resp["job"]["state"] in ("completed", "failed", "cancelled"):
                        break
                    threading.Event().wait(0.1)
                self.assertEqual(trace_resp["job"]["state"], "completed")
                self.assertGreaterEqual(len(received), 1)
            finally:
                server.should_exit = True
                thread.join(timeout=5)
                proxy.shutdown()
                proxy.server_close()
                proxy_thread.join(timeout=5)

    def test_gateway_connection_and_config_builder(self):
        import http.server
        from azworxquant.v6.terminal_broker import build_gateway_config, test_gateway_connection

        state = {"status": 200, "payload": {"data": [{"id": "custom-only"}]}}

        class _ConnHandler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(state["status"])
                body = json.dumps(state["payload"]).encode("utf-8")
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_args):
                return

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _ConnHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            base = f"http://127.0.0.1:{server.server_address[1]}/v1"
            no_auto = test_gateway_connection(base, "sk-test")
            self.assertTrue(no_auto["ok"])
            self.assertIsNone(no_auto["resolved_model"])
            selected = test_gateway_connection(base, "sk-test", requested_model="custom-only")
            self.assertEqual(selected["resolved_model"], "custom-only")
            missing = test_gateway_connection(base, "sk-test", requested_model="missing")
            self.assertFalse(missing["ok"])

            state["payload"] = {"default_model": "auto-route-1", "data": [{"id": "other"}, {"id": "auto-route-1"}]}
            ok = test_gateway_connection(base, "sk-test")
            self.assertTrue(ok["ok"])
            self.assertEqual(ok["resolved_model"], "auto-route-1")

            for code, expected_err in ((401, "authentication_failed"), (429, "rate_limited")):
                state["status"] = code
                res = test_gateway_connection(base, "sk-test")
                self.assertFalse(res["ok"])
                self.assertEqual(res["error"], expected_err)

            state.update(status=200, payload={"data": []})
            empty = test_gateway_connection(base, "sk-test")
            self.assertFalse(empty["ok"])
            self.assertEqual(empty["error"], "unavailable_route")

            free_cfg = build_gateway_config(base, "auto-route-1", tier="free")
            self.assertEqual(free_cfg["mode"], "free-only")
            self.assertEqual(set(free_cfg["routes"]), set(orchestrator.ROLES))
            from azworxquant.v6.ai_gateway import OpenAICompatibleAdapter, parse_registry

            combo_cfg = build_gateway_config(base, "azworxquant", response_models=(
                "tinsel-alpha-free", "deepseek-v4.1-flash-free",
            ))
            profile = parse_registry(combo_cfg).providers["gateway"]
            self.assertEqual(profile.timeout_seconds, 60)
            adapter = OpenAICompatibleAdapter(profile)
            response = {
                "model": "tinsel-alpha-free",
                "choices": [{"finish_reason": "stop", "message": {
                    "content": '{"summary":"Synthetic review","limits_mutable":false}',
                }}],
            }
            self.assertEqual(adapter.decode("structured_output", "azworxquant", response, None),
                             "Synthetic review")
            response["model"] = "unapproved-model"
            with self.assertRaisesRegex(AttemptError, "^response_unexpected_model$"):
                adapter.decode("structured_output", "azworxquant", response, None)
            paid_cfg = build_gateway_config(base, "auto-route-1", tier="paid", cost_nano_usd=1000000)
            self.assertEqual(paid_cfg["mode"], "budget-controlled")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

    def test_provider_settings_edge_ui(self):
        from importlib.util import find_spec

        if os.name != "nt":
            self.skipTest("Microsoft Edge provider settings scenario requires Windows")
        if find_spec("playwright") is None:
            if os.getenv("AQ_REQUIRE_BROWSER") == "1":
                self.fail("pinned Playwright dependency required for Microsoft Edge")
            self.skipTest("optional Playwright dependency unavailable")
        require_terminal()

        import http.server
        import socket
        import urllib.request
        import uvicorn
        from azworxquant.v6.terminal import create_app

        from playwright.sync_api import sync_playwright

        with _loopback_provider() as (chat_port, received, _state):
            class _GatewayHandler(http.server.BaseHTTPRequestHandler):
                def do_GET(self):
                    if self.path == "/v1/models":
                        body = json.dumps({"data": [{"id": "auto"}]}).encode("utf-8")
                        self.send_response(200)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)
                        return
                    self.send_response(404)
                    self.end_headers()

                def do_POST(self):
                    length = int(self.headers.get("Content-Length", "0"))
                    raw = self.rfile.read(length)
                    req = urllib.request.Request(
                        f"http://127.0.0.1:{chat_port}{self.path}",
                        data=raw,
                        headers={"Content-Type": "application/json", "Authorization": self.headers.get("Authorization", "")},
                        method="POST",
                    )
                    with urllib.request.urlopen(req, timeout=5) as resp:
                        out = resp.read()
                        self.send_response(resp.status)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(out)))
                        self.end_headers()
                        self.wfile.write(out)

                def log_message(self, *_args):
                    return

            gw = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _GatewayHandler)
            gw_thread = threading.Thread(target=gw.serve_forever, daemon=True)
            gw_thread.start()
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                with socket.socket() as s:
                    s.bind(("127.0.0.1", 0))
                    port = s.getsockname()[1]
                origin = f"http://127.0.0.1:{port}"
                token = token_urlsafe(24)
                app = create_app(root, port=port, bootstrap_token=token)
                server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
                thread = threading.Thread(target=server.run, daemon=True)
                thread.start()
                try:
                    for _ in range(50):
                        if server.started:
                            break
                        threading.Event().wait(0.05)
                    gw_url = f"http://127.0.0.1:{gw.server_address[1]}/v1"
                    with sync_playwright() as p:
                        browser = p.chromium.launch(channel="msedge", headless=True)
                        page = browser.new_page()
                        page.goto(origin)
                        page.locator("input").first.fill(token)
                        page.locator("form button").first.click()
                        page.get_by_text("Provider Settings").click()
                        page.get_by_label("API Base URL").fill(gw_url)
                        page.get_by_label("API Key (session-only)").fill("fixture-credential-for-edge")
                        page.get_by_role("button", name="Test Connection").click()
                        page.get_by_text("Connection OK (route: auto)").wait_for(timeout=5000)
                        page.get_by_text("Advanced Settings", exact=True).click()
                        page.get_by_label("Gateway timeout (seconds)").fill("45")
                        page.get_by_role("button", name="Save & Connect").click()
                        page.get_by_text("Gateway connected and active for AI research features (session-only).").wait_for(timeout=5000)
                        self.assertEqual(page.get_by_label("API Key (session-only)").input_value(), "")
                        page.get_by_text("Research Orchestrator").click()
                        page.get_by_label("Evidence dataset").select_option("strategy-lab-aligned-v2")
                        page.get_by_label("Council mode").select_option("configured-external")
                        page.get_by_role("button", name="Start synthetic session").click()
                        page.locator(".session-progress").get_by_text("completed").wait_for(timeout=15000)
                        browser.close()
                    saved_cfg = (root / "gateway_provider.json").read_text(encoding="utf-8")
                    self.assertNotIn("fixture-credential-for-edge", saved_cfg)
                    self.assertEqual(json.loads(saved_cfg)["providers"][0]["timeout_seconds"], 45)
                finally:
                    server.should_exit = True
                    thread.join(timeout=5)
                    gw.shutdown()
                    gw.server_close()
                    gw_thread.join(timeout=5)

    def test_fresh_launch_save_connect_and_research_job(self):
        require_terminal()
        import http.cookiejar
        import http.server
        import socket
        import urllib.request
        import uvicorn
        from azworxquant.v6.terminal import create_app

        def _req(opener, url, origin, method="GET", payload=None):
            data = json.dumps(payload).encode("utf-8") if payload is not None else None
            headers = {"Origin": origin, "X-AQ-Local": "1"}
            if data is not None:
                headers["Content-Type"] = "application/json"
            req = urllib.request.Request(url, data=data, headers=headers, method=method)
            with opener.open(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))

        with tempfile.TemporaryDirectory() as tmp, _loopback_provider() as (gw_port, received, provider_state):
            provider_state["returned_model"] = "tinsel-alpha-free"
            class _ModelsAndChatHandler(http.server.BaseHTTPRequestHandler):
                def do_GET(self):
                    if self.path == "/v1/models":
                        body = json.dumps({"data": [{"id": "azworxquant"}]}).encode("utf-8")
                        self.send_response(200)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)
                        return
                    self.send_response(404)
                    self.end_headers()

                def do_POST(self):
                    length = int(self.headers.get("Content-Length", "0"))
                    raw = self.rfile.read(length)
                    req = urllib.request.Request(
                        f"http://127.0.0.1:{gw_port}{self.path}",
                        data=raw,
                        headers={"Content-Type": "application/json", "Authorization": self.headers.get("Authorization", "")},
                        method="POST",
                    )
                    with urllib.request.urlopen(req, timeout=5) as resp:
                        out = resp.read()
                        self.send_response(resp.status)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(out)))
                        self.end_headers()
                        self.wfile.write(out)

                def log_message(self, *_args):
                    return

            proxy = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _ModelsAndChatHandler)
            proxy_thread = threading.Thread(target=proxy.serve_forever, daemon=True)
            proxy_thread.start()
            root = Path(tmp)
            with socket.socket() as s:
                s.bind(("127.0.0.1", 0))
                port = s.getsockname()[1]
            origin = f"http://127.0.0.1:{port}"
            token = token_urlsafe(24)
            app = create_app(root, port=port, bootstrap_token=token)
            server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
            thread = threading.Thread(target=server.run, daemon=True)
            thread.start()
            try:
                for _ in range(50):
                    if server.started:
                        break
                    threading.Event().wait(0.05)
                opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
                login_status, _ = _req(opener, f"{origin}/api/v1/session", origin, method="POST", payload={"token": token})
                self.assertEqual(login_status, 200)
                gw_url = f"http://127.0.0.1:{proxy.server_address[1]}/v1"
                conn_status, _ = _req(
                    opener,
                    f"{origin}/api/v1/providers/connect",
                    origin,
                    method="POST",
                    payload={"base_url": gw_url, "secret": "fixture-credential-for-connect", "tier": "free",
                             "model": "azworxquant", "response_models": ["tinsel-alpha-free", "fallback-model"],
                             "max_output_tokens": 900, "proposal_max_output_tokens": 1800,
                             "output_token_parameter": "max_completion_tokens"},
                )
                self.assertEqual(conn_status, 200)
                self.assertEqual(app.state.jobs.research_sources.get("provider"), str((root / "gateway_provider.json").resolve()))
                submit_status, job = _req(
                    opener,
                    f"{origin}/api/v1/orchestrator",
                    origin,
                    method="POST",
                    payload={
                        "dataset": aligned.DATASET,
                        "mode": "configured-external",
                        "external_authorized": True,
                        "enabled_evidence": ["market", "structure"],
                        "max_cycles": 1,
                        "experiment_budget": 1,
                        "request_budget": 7,
                        "token_budget": 16384,
                        "cost_budget": 0,
                    },
                )
                self.assertEqual(submit_status, 202)
                for _ in range(120):
                    _, trace_resp = _req(opener, f"{origin}/api/v1/orchestrator/{job['id']}", origin)
                    if trace_resp["job"]["state"] in ("completed", "failed", "cancelled"):
                        break
                    threading.Event().wait(0.1)
                self.assertEqual(trace_resp["job"]["state"], "completed")
                self.assertEqual(len(received), 7)
                payloads = [json.loads(raw) for _, _, raw in received]
                self.assertEqual([request["max_completion_tokens"] for request in payloads],
                                 [900, 900, 900, 900, 1800, 900, 900])
                self.assertTrue(all(request["model"] == "azworxquant" and "max_tokens" not in request
                                    for request in payloads))
                council = next(row["output"] for row in trace_resp["trace"] if row["stage"] == "council")
                self.assertEqual(council["usage"]["successful"], 7)
                self.assertEqual({attempt["returned_model"] for attempt in council["attempts"]}, {"tinsel-alpha-free"})
                self.assertIsNotNone(council["suggestion"])
                self.assertTrue(any(row["stage"] == "experiment" and row["status"] == "completed"
                                    for row in trace_resp["trace"]))
                self.assertNotIn("fixture-credential-for-connect", (root / "gateway_provider.json").read_text())
            finally:
                server.should_exit = True
                thread.join(timeout=5)
                proxy.shutdown()
                proxy.server_close()
                proxy_thread.join(timeout=5)

            restarted = create_app(root, port=port, bootstrap_token=token)
            server = uvicorn.Server(uvicorn.Config(restarted, host="127.0.0.1", port=port, log_level="error"))
            thread = threading.Thread(target=server.run, daemon=True)
            thread.start()
            try:
                for _ in range(50):
                    if server.started:
                        break
                    threading.Event().wait(0.05)
                opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
                status, _ = _req(opener, f"{origin}/api/v1/session", origin, method="POST", payload={"token": token})
                self.assertEqual(status, 200)
                _, result = _req(opener, f"{origin}/api/v1/providers", origin)
                saved = result["data"]
                self.assertEqual(saved["saved_gateway"], {"base_url": gw_url, "model": "azworxquant"})
                self.assertEqual(saved["terminal_inference"], "offline-only")
                self.assertFalse(saved["profiles"][0]["credential_configured"])
                self.assertEqual(saved["profiles"][0]["max_output_tokens"], 900)
                self.assertEqual(saved["profiles"][0]["proposal_max_output_tokens"], 1800)
                self.assertEqual(saved["profiles"][0]["output_token_parameter"], "max_completion_tokens")
                _, persisted = _req(opener, f"{origin}/api/v1/jobs/{job['id']}", origin)
                self.assertEqual(persisted["state"], "completed")
            finally:
                server.should_exit = True
                thread.join(timeout=5)


if __name__ == "__main__":
    unittest.main()
