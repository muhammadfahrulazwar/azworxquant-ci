"""Controlled exact overage, broker-owned reconciliation and Terminal workflow."""
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.util import find_spec
import json
import os
from pathlib import Path
import socket
import sqlite3
from tempfile import TemporaryDirectory
import threading
from time import monotonic
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from azworxquant.v6 import forecast_lab, orchestrator, research_evidence, terminal_worker
from azworxquant.v6.ai_gateway import AIGateway, AttemptError, OpenAICompatibleAdapter, ResearchInput, load_registry
from azworxquant.v6.prediction import verified_predictions
from azworxquant.v6.terminal_broker import TerminalBroker, accounting_history, build_gateway_config
from test_v6_mission18 import Client, poll, require_terminal
from test_v6_mission22b import _fake_external_transport, _write_gateway_config

SPEC = {"mode": "configured-external", "external_authorized": True, "request_budget": 7,
        "provider_request_budget": 7, "token_budget": 16384, "cost_budget": 0}


def profile(root, headroom, port=None):
    path = _write_gateway_config(root / "provider.json", port=port)
    cfg = json.loads(path.read_bytes())
    p = cfg["providers"][0]
    p.update(reservation_headroom_tokens=headroom, max_output_tokens=512)
    cfg["limits"]["tokens"] = p["limits"]["tokens"] = 16384
    p["model_aliases"] = {"test-model": "authorized-upstream"}
    path.write_text(json.dumps(cfg))
    return path


def response(_profile, _path, _secret, body):
    base = json.loads(_fake_external_transport(returned_model="authorized-upstream")(
        _profile, _path, _secret, body))
    base["usage"] = {"prompt_tokens": 1094, "completion_tokens": 386, "total_tokens": 1480,
                     "completion_tokens_details": {"reasoning_tokens": 200}}
    base["reported_cost_nano_usd"] = 0
    return json.dumps(base).encode()



def reasoning_response(profile, path, secret, body):
    request = json.loads(body)
    proposal = "candidate_grid" in json.loads(request["messages"][1]["content"])
    reply = json.loads(response(profile, path, secret, body))
    required = 768 if proposal else 600
    limit = request[profile.output_token_parameter]
    completion = min(required, limit)
    reply["usage"].update(
        completion_tokens=completion, total_tokens=1094 + completion,
        completion_tokens_details={"reasoning_tokens": min(completion, 650 if proposal else 468)},
    )
    if limit < required:
        reply["choices"][0].update(finish_reason="length", message={"content": '{"summary":'})
    return json.dumps(reply).encode()

def exact_body(letter="x"):
    payload = {"model": "test-model", "max_tokens": 512, "messages": [
        {"role": "system", "content": "Research only. Role: MacroAnalyst."},
        {"role": "user", "content": "{}"}]}
    raw = json.dumps(payload, separators=(",", ":")).encode()
    payload["messages"][0]["content"] += letter * (556 - len(raw))
    return json.dumps(payload, separators=(",", ":")).encode()


def save_evidence(name, body):
    if folder := os.getenv("AQ_M27_EVIDENCE"):
        root = Path(folder)
        root.mkdir(parents=True, exist_ok=True)
        (root / f"{name}.json").write_text(json.dumps(body, indent=2) + "\n")


class BrokerTests(unittest.TestCase):
    def test_timeout_configuration_preserves_combo_routing(self):
        base = "http://127.0.0.1:20128/v1"
        for value, expected in ((None, 60), (1, 1), (45, 45), (60, 60)):
            cfg = build_gateway_config(base, "azworxquant", timeout_seconds=value)
            self.assertEqual(cfg["providers"][0]["timeout_seconds"], expected)
            self.assertTrue(all(chain == [{"provider": "gateway", "model": "azworxquant"}]
                                for chain in cfg["routes"].values()))
        for invalid in (0, 61, True, 1.5, "60"):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                build_gateway_config(base, "azworxquant", timeout_seconds=invalid)

    def test_reasoning_truncation_and_sanitized_diagnostics(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            cfg_path = profile(root, 1024)
            registry = load_registry(cfg_path)
            route, = registry.routes["MacroAnalyst"]
            evidence = ResearchInput("fixture", "synthetic", 0, 0, 0, 0)
            diagnostics = {}
            for case, expected in (
                ("length", "response_truncated"),
                ("missing", "response_missing_content"),
                ("bad_content", "response_malformed_json"),
                ("bad_envelope", "response_malformed_json"),
                ("schema", "response_invalid_schema"),
                ("model", "response_unexpected_model"),
                ("finish", "response_unsupported_finish_reason"),
            ):
                def respond(*args):
                    raw = reasoning_response(*args)
                    if case == "length":
                        return raw
                    if case == "bad_envelope":
                        return b'{"model":'
                    data = json.loads(raw)
                    choice = data["choices"][0]
                    choice["finish_reason"] = "stop"
                    choice["message"]["content"] = {
                        "missing": None, "bad_content": '{"summary":',
                        "schema": '{"summary":"ok","limits_mutable":true}',
                    }.get(case, '{"summary":"ok","limits_mutable":false}')
                    if case == "model":
                        data["model"] = "unapproved-provider-id"
                    if case == "finish":
                        choice["finish_reason"] = "tool_calls"
                    return json.dumps(data).encode()

                with self.subTest(case=case):
                    broker = TerminalBroker(cfg_path, {"mock-a": "fixture-secret"}, transport=respond)

                    def exchange(provider, path, _secret, body):
                        return broker(provider.id, path, body, session_cfg=SPEC, work=root / case, cycle=1)

                    gateway = AIGateway(registry, transport=exchange, broker_managed=True)
                    with patch.dict(gateway._keys, {"mock-a": "fixture-secret"}):
                        with self.assertRaisesRegex(AttemptError, f"^{expected}$"):
                            gateway._execute(route, "structured_output", "MacroAnalyst", evidence, single_attempt=True)
                    event, = gateway.usage_report()["events"]
                    row, = accounting_history(root / "jobs.sqlite", case)
                    self.assertEqual(event["result"], expected)
                    self.assertIsNone(event["returned_model"])
                    self.assertNotIn("unapproved-provider-id", json.dumps(row))
                    if case != "bad_envelope":
                        self.assertEqual(row["charged_tokens"], 1606)
                        self.assertEqual(row["reasoning_tokens"], 468)
                    else:
                        self.assertEqual(row["charged_tokens"], row["reserved_tokens"])
                    diagnostics[case] = {"category": expected, "accounting": row}
            save_evidence("compatibility-diagnostics", diagnostics)

    def test_proposal_contract_and_field_diagnostics(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            registry = load_registry(profile(root, 1024))
            route, = registry.routes["ChallengerProposer"]
            provider = registry.providers[route.provider]
            scoped = {"candidate_grid": {"c1": {"lookback": 3, "dip_cents": 20},
                                         "c2": {"lookback": 5, "dip_cents": 20}},
                      "evidence": {"e1": {"source": "features", "reference": "fixture-id"}}}
            evidence = ResearchInput("fixture", "synthetic", 0, 0, 0, 0, scoped=scoped)
            adapter = OpenAICompatibleAdapter(provider)
            _, request = adapter.request("structured_output", route, "ChallengerProposer", evidence)
            example = json.loads(request["messages"][0]["content"].split("Format example: ", 1)[1])
            valid = {**example, "candidate_id": "c2"}
            variants = (
                ("missing_candidate", {"evidence_ids": ["e1"], "reasoning": valid["reasoning"]},
                 "candidate_id", "missing_field"),
                ("missing_citations", {"candidate_id": "c2", "reasoning": valid["reasoning"]},
                 "evidence_ids", "missing_field"),
                ("missing_reasoning", {"candidate_id": "c2", "evidence_ids": ["e1"]},
                 "reasoning", "missing_field"),
                ("wrapped", {"proposal": valid}, "candidate_id", "missing_field"),
                ("override", {**valid, "UNTRUSTED_FIELD_FIXTURE": {"lookback": 999}},
                 "proposal", "unexpected_field"),
                ("candidate_object", {**valid, "candidate_id": {"lookback": 5, "dip_cents": 20}},
                 "candidate_id", "invalid_type"),
                ("candidate_unknown", {**valid, "candidate_id": "UNTRUSTED_CANDIDATE_FIXTURE"},
                 "candidate_id", "invalid_candidate"),
                ("citations_type", {**valid, "evidence_ids": "e1"}, "evidence_ids", "invalid_type"),
                ("citations_item", {**valid, "evidence_ids": [True]}, "evidence_ids", "invalid_type"),
                ("citations_empty", {**valid, "evidence_ids": []}, "evidence_ids", "empty_list"),
                ("citations_unknown", {**valid, "evidence_ids": ["UNTRUSTED_CITATION_FIXTURE"]},
                 "evidence_ids", "unknown_reference"),
                ("citations_duplicate", {**valid, "evidence_ids": ["e1", "e1"]},
                 "evidence_ids", "duplicate_reference"),
                ("reasoning_type", {**valid, "reasoning": None}, "reasoning", "invalid_type"),
                ("reasoning_empty", {**valid, "reasoning": " "}, "reasoning", "invalid_length"),
                ("reasoning_long", {**valid, "reasoning": "a" * 161}, "reasoning", "invalid_length"),
                ("reasoning_words", {**valid, "reasoning": "a " * 31}, "reasoning", "invalid_length"),
                ("reasoning_nonprintable", {**valid, "reasoning": "Testing\x00 evidence"},
                 "reasoning", "non_printable"),
                ("reasoning_link", {**valid, "reasoning": "https://example.invalid/UNTRUSTED_FIXTURE"},
                 "reasoning", "disallowed_content"),
                ("array", [valid], "proposal", "invalid_type"),
            )
            observed = {}
            for label, payload, field, issue in variants + (("example", example, None, None), ("valid", valid, None, None)):
                def respond(*args):
                    data = json.loads(response(*args))
                    data["choices"][0]["message"]["content"] = json.dumps(payload)
                    return json.dumps(data).encode()

                with self.subTest(label=label):
                    gateway = AIGateway(registry, transport=respond)
                    with patch.dict(gateway._keys, {route.provider: "fixture-secret"}):
                        if field is None:
                            selected, _, _ = gateway._execute(route, "structured_output", "ChallengerProposer", evidence)
                            self.assertEqual(selected, payload)
                            continue
                        with self.assertRaisesRegex(AttemptError, "^response_invalid_schema$"):
                            gateway._execute(route, "structured_output", "ChallengerProposer", evidence)
                    event, = gateway.usage_report()["events"]
                    self.assertEqual(event["proposal_validation"], {"field": field, "issue": issue})
                    self.assertNotIn("UNTRUSTED", json.dumps(event))
                    self.assertEqual(event["charged_tokens"], 1480)
                    observed[label] = event["proposal_validation"]
            for malformed in ('{"candidate_id":"c1","candidate_id":"c2"}',
                              "```json\n" + json.dumps(valid) + "\n```"):
                def malformed_reply(*args):
                    data = json.loads(response(*args))
                    data["choices"][0]["message"]["content"] = malformed
                    return json.dumps(data).encode()

                gateway = AIGateway(registry, transport=malformed_reply)
                with patch.dict(gateway._keys, {route.provider: "fixture-secret"}):
                    with self.assertRaisesRegex(AttemptError, "^response_malformed_json$"):
                        gateway._execute(route, "structured_output", "ChallengerProposer", evidence)
            save_evidence("proposal-field-diagnostics", observed)

    def test_output_parameter_and_profile_bounds(self):
        base = "http://127.0.0.1:20128/v1"
        for outputs in (
            {"max_output_tokens": 0}, {"max_output_tokens": 16385},
            {"max_output_tokens": True}, {"proposal_max_output_tokens": 512},
            {"output_token_parameter": "temperature"},
        ):
            with self.subTest(outputs=outputs), self.assertRaises(ValueError):
                build_gateway_config(base, "auto", **outputs)
        with TemporaryDirectory() as temp:
            root = Path(temp)
            path = profile(root, 1024)
            cfg = json.loads(path.read_bytes())
            cfg["providers"][0].update(output_token_parameter="max_completion_tokens",
                                       proposal_max_output_tokens=1024)
            path.write_text(json.dumps(cfg))
            broker = TerminalBroker(path, {"mock-a": "fixture-secret"}, transport=response)
            registry = broker.registry
            route, = registry.routes["MacroAnalyst"]
            evidence = ResearchInput("fixture", "synthetic", 0, 0, 0, 0)

            def exchange(provider, path, _secret, body):
                sent = json.loads(body)
                self.assertEqual(sent["max_completion_tokens"], 512)
                self.assertNotIn("max_tokens", sent)
                return broker(provider.id, path, body, session_cfg=SPEC, work=root / "new-field", cycle=1)

            gateway = AIGateway(registry, transport=exchange, broker_managed=True)
            with patch.dict(gateway._keys, {"mock-a": "fixture-secret"}):
                _, _, meta = gateway._execute(route, "structured_output", "MacroAnalyst", evidence, single_attempt=True)
            self.assertEqual(meta["charged_tokens"], 1480)
            invalid = json.loads(exact_body())
            invalid.pop("max_tokens")
            invalid["max_completion_tokens"] = 1024
            with self.assertRaisesRegex(AttemptError, "^invalid_request_payload$"):
                broker("mock-a", "/chat/completions", json.dumps(invalid).encode(),
                       session_cfg=SPEC, work=root / "wrong-stage", cycle=1)
            self.assertEqual(accounting_history(root / "jobs.sqlite", "wrong-stage"), [])

    def test_loopback_gateway_slow_success_and_session_bounded_timeout(self):
        sent = threading.Event()
        release = threading.Event()
        requests = []

        class Provider(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                requests.append(self.path)
                if len(requests) == 1:
                    # Reproduce a successful provider response beyond the former 25-second cap.
                    threading.Event().wait(26)
                else:
                    release.wait(5)
                raw = response(None, self.path, None, body)
                try:
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)
                except (ConnectionError, OSError):
                    pass
                finally:
                    sent.set()

            def log_message(self, *_args):
                pass

        with TemporaryDirectory() as temp, ThreadingHTTPServer(("127.0.0.1", 0), Provider) as server:
            worker = threading.Thread(target=server.serve_forever, daemon=True)
            worker.start()
            try:
                root = Path(temp)
                path = profile(root, 1024, server.server_port)
                cfg = json.loads(path.read_bytes())
                cfg["providers"][0]["timeout_seconds"] = 60
                path.write_text(json.dumps(cfg))
                broker = TerminalBroker(path, {"mock-a": "fixture-secret"})
                started = monotonic()
                broker("mock-a", "/chat/completions", exact_body(), session_cfg=SPEC,
                       work=root / "slow", cycle=1, deadline=started + 45)
                slow, = accounting_history(root / "jobs.sqlite", "slow")
                self.assertGreater(slow["latency_ms"], 25_000)
                self.assertEqual(slow["charged_tokens"], 1480)
                sent.clear()
                started = monotonic()
                with self.assertRaisesRegex(AttemptError, "^timeout$"):
                    broker("mock-a", "/chat/completions", exact_body(), session_cfg=SPEC,
                           work=root / "expired", cycle=1, deadline=started + 0.7)
                self.assertLess(monotonic() - started, 3)
                release.set()
                self.assertTrue(sent.wait(5))
                timed_out, = accounting_history(root / "jobs.sqlite", "expired")
                self.assertIsNone(timed_out["reported_tokens"])
                self.assertEqual(timed_out["charged_tokens"], 2156)
                self.assertEqual(len(requests), 2)
                save_evidence("bounded-loopback", {"slow": slow, "timeout": timed_out})
            finally:
                release.set()
                server.shutdown()
                worker.join()

    def test_late_usage_is_booked_but_cancelled_response_is_discarded(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            cfg = profile(root, 512)
            entered, release, cancelled = threading.Event(), threading.Event(), threading.Event()

            def delayed(*args):
                entered.set()
                self.assertTrue(release.wait(5))
                return response(*args)

            broker = TerminalBroker(cfg, {"mock-a": "fixture-secret"}, transport=delayed)
            arguments = ("mock-a", "/chat/completions", exact_body())
            context = {"session_cfg": SPEC, "work": root / "late", "cycle": 1}
            with ThreadPoolExecutor(max_workers=1) as pool:
                result = pool.submit(broker, *arguments, **context, cancelled=cancelled.is_set)
                try:
                    self.assertTrue(entered.wait(5))
                    cancelled.set()
                finally:
                    release.set()
                with self.assertRaisesRegex(AttemptError, "^operator_cancelled$"):
                    result.result()
            row, = accounting_history(root / "jobs.sqlite", "late")
            self.assertEqual(row["charged_tokens"], 1480)
            self.assertEqual(row["reported_cost_nano_usd"], 0)
            restarted = TerminalBroker(cfg, {"mock-a": "fixture-secret"}, transport=response)
            with self.assertRaisesRegex(AttemptError, "broker_duplicate_request"):
                restarted(*arguments, **context)
            with self.assertRaisesRegex(AttemptError, "^timeout$"):
                restarted(*arguments, **{**context, "work": root / "not-sent"}, deadline=monotonic() - 1)
            self.assertEqual(accounting_history(root / "jobs.sqlite", "not-sent"), [])
            save_evidence("late-cancelled-usage", row)

    def test_exact_mission22b_overage_then_authorized_headroom(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            body = exact_body()
            self.assertEqual(len(body) + 64 + 512, 1132)
            artifact = {}
            for headroom in (0, 512):
                broker = TerminalBroker(profile(root, headroom), {"mock-a": "fixture-secret"}, transport=response)
                job = f"job-{headroom}"
                if headroom:
                    raw = broker("mock-a", "/chat/completions", body, session_cfg=SPEC, work=root / job, cycle=1)
                    self.assertEqual(json.loads(raw)["usage"]["total_tokens"], 1480)
                else:
                    with self.assertRaisesRegex(AttemptError, "provider_usage_overage"):
                        broker("mock-a", "/chat/completions", body, session_cfg=SPEC, work=root / job, cycle=1)
                row, = accounting_history(root / "jobs.sqlite", job)
                self.assertEqual(row["reserved_tokens"], 1132 + headroom)
                self.assertEqual(row["reported_tokens"], 1480)
                self.assertEqual(row["reasoning_tokens"], 200)
                self.assertEqual(row["reported_cost_nano_usd"], 0)
                self.assertEqual(row["charged_tokens"], 1480)
                artifact[str(headroom)] = row
            save_evidence("exact-overage", artifact)

    def test_effective_charge_releases_headroom_and_enforces_hard_cap(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            cfg = profile(root, 512)
            broker = TerminalBroker(cfg, {"mock-a": "fixture-secret"}, transport=response)
            spec = {**SPEC, "token_budget": 3200}
            for letter in "xy":
                broker("mock-a", "/chat/completions", exact_body(letter), session_cfg=spec, work=root / "job", cycle=1)
            with self.assertRaisesRegex(AttemptError, "token_budget_exhausted"):
                broker("mock-a", "/chat/completions", exact_body("z"), session_cfg=spec, work=root / "job", cycle=1)
            rows = accounting_history(root / "jobs.sqlite", "job")
            self.assertEqual(len(rows), 2)
            self.assertEqual(sum(row["charged_tokens"] for row in rows), 2960)

    def test_missing_usage_is_not_zero_and_invalid_reasoning_latches(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            path = profile(root, 512)

            def missing(*args):
                body = json.loads(response(*args))
                body.pop("usage")
                body.pop("reported_cost_nano_usd")
                return json.dumps(body).encode()

            def invalid(*args):
                body = json.loads(response(*args))
                body["usage"]["completion_tokens_details"]["reasoning_tokens"] = 387
                return json.dumps(body).encode()

            broker = TerminalBroker(path, {"mock-a": "fixture-secret"}, transport=missing)
            broker("mock-a", "/chat/completions", exact_body(), session_cfg=SPEC, work=root / "missing", cycle=1)
            row, = accounting_history(root / "jobs.sqlite", "missing")
            self.assertEqual(row["usage_state"], "unavailable")
            self.assertIsNone(row["reported_tokens"])
            self.assertEqual(row["charged_tokens"], 1644)
            broker = TerminalBroker(path, {"mock-a": "fixture-secret"}, transport=invalid)
            with self.assertRaisesRegex(AttemptError, "invalid_usage"):
                broker("mock-a", "/chat/completions", exact_body(), session_cfg=SPEC, work=root / "invalid", cycle=1)
            with self.assertRaisesRegex(AttemptError, "provider_usage_overage"):
                broker("mock-a", "/chat/completions", exact_body("y"), session_cfg=SPEC, work=root / "invalid", cycle=1)

    def test_concurrent_timeout_reservation_survives_new_broker(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            path = profile(root, 512)
            spec = {**SPEC, "token_budget": 3000}
            entered, release = threading.Event(), threading.Event()

            def timed_out(*_args):
                entered.set()
                if not release.wait(timeout=5):
                    raise AssertionError("timed-out request was not released")
                raise AttemptError("timeout")

            broker = TerminalBroker(path, {"mock-a": "fixture-secret"}, transport=timed_out)

            def call(subject, letter):
                return subject("mock-a", "/chat/completions", exact_body(letter),
                               session_cfg=spec, work=root / "job", cycle=1)

            with ThreadPoolExecutor(max_workers=1) as pool:
                pending = pool.submit(call, broker, "x")
                try:
                    self.assertTrue(entered.wait(timeout=5))
                    with self.assertRaisesRegex(AttemptError, "token_budget_exhausted"):
                        call(broker, "y")
                finally:
                    release.set()
                with self.assertRaisesRegex(AttemptError, "^timeout$"):
                    pending.result()
            restarted = TerminalBroker(path, {"mock-a": "fixture-secret"}, transport=response)
            with self.assertRaisesRegex(AttemptError, "broker_duplicate_request"):
                call(restarted, "x")
            with self.assertRaisesRegex(AttemptError, "token_budget_exhausted"):
                call(restarted, "y")
            row, = accounting_history(root / "jobs.sqlite", "job")
            self.assertEqual(row["charged_tokens"], 1644)
            self.assertEqual(row["usage_state"], "pending")


@contextmanager
def terminal(root, bundle=None, license_path=None, *, transport=response, output_limits=None):
    import uvicorn
    from azworxquant.v6.terminal import create_app

    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    token = "mission27-bounded-mock-council"
    os.environ["AQ_M27_TEST_SECRET"] = "synthetic-mission27-credential"
    path = profile(root, 1024)
    cfg = json.loads(path.read_bytes())
    cfg["providers"][0]["api_key_env_var"] = "AQ_M27_TEST_SECRET"
    if output_limits:
        cfg["providers"][0].update(zip(("max_output_tokens", "proposal_max_output_tokens"), output_limits))
    path.write_text(json.dumps(cfg))
    app = create_app(root / "jobs", port=port, bootstrap_token=token, provider_config=path,
                     bundle=Path(bundle) if bundle else None, license_path=Path(license_path) if license_path else None,
                     external_authorized=True, external_transport=transport)
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    try:
        poll(lambda: server.started, bool)
        yield f"http://127.0.0.1:{port}", token
    finally:
        server.should_exit = True
        thread.join(timeout=8)
        os.environ.pop("AQ_M27_TEST_SECRET", None)


class SupervisorTests(unittest.TestCase):
    def test_worker_ipc_accepts_response_after_old_30_second_cutoff(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            clock = [100.0]

            def advance(_interval):
                clock[0] = 131.0
                request = json.loads((root / "broker_req_fixture.json").read_bytes())
                self.assertEqual(request["deadline"], 149.0)
                (root / "broker_resp_fixture.json").write_text(json.dumps({
                    "id": request["id"], "body_b64": base64.b64encode(b"mock reply").decode(),
                }))

            exchange = terminal_worker.broker_transport(root, "fixture", 1, 149.0)
            with patch.object(terminal_worker, "time", SimpleNamespace(monotonic=lambda: clock[0], sleep=advance)):
                raw = exchange(SimpleNamespace(id="gateway"), "/chat/completions", "fixture-secret", exact_body())
            self.assertEqual(raw, b"mock reply")
            self.assertEqual(clock[0], 131.0)

    def test_session_deadline_and_cancellation_do_not_wait_for_late_provider(self):
        require_terminal()
        entered, release = threading.Event(), threading.Event()
        requests = []

        def delayed(*args):
            requests.append(args[1])
            entered.set()
            if not release.wait(16):
                raise AssertionError("test did not release provider")
            return response(*args)

        with TemporaryDirectory() as temp:
            root = Path(temp)
            with terminal(root, transport=delayed) as (origin, token):
                client = Client(origin)
                client.login(token)
                for operator_cancel in (False, True):
                    entered.clear()
                    release.clear()
                    try:
                        status, job = client.call("/orchestrator", {
                            **SPEC, "dataset": research_evidence.DATASET,
                            "wall_seconds": 12 if operator_cancel else 6,
                            "max_cycles": 1, "experiment_budget": 1,
                        })
                        self.assertEqual(status, 202)
                        self.assertTrue(entered.wait(5))
                        if operator_cancel:
                            self.assertEqual(client.call("/jobs/" + job["id"] + "/cancel", {})[0], 200)
                        route = "/orchestrator/" + job["id"]
                        result = poll(lambda: client.call(route)[1],
                                      lambda r: r["job"]["state"] in ("completed", "cancelled"), timeout=10)
                        self.assertEqual(result["job"]["state"], "cancelled" if operator_cancel else "completed")
                        self.assertEqual(result["trace"][-1]["output"]["stop"],
                                         "operator_cancelled" if operator_cancel else "runtime_limit_exceeded")
                        row, = result["broker_accounting"]
                        self.assertIsNone(row["reported_tokens"])
                    finally:
                        release.set()
                    settled = poll(lambda: accounting_history(root / "jobs" / "jobs.sqlite", job["id"]),
                                   lambda rows: bool(rows) and rows[0]["reported_tokens"] is not None)
                    self.assertEqual(settled[0]["charged_tokens"], 1480)
                    save_evidence("supervisor-cancel" if operator_cancel else "supervisor-deadline", {
                        "state": result["job"]["state"], "terminal": result["trace"][-1]["output"],
                        "before_late_response": row, "after_late_response": settled[0],
                    })
                self.assertEqual(len(requests), 2)


class ForecastTests(unittest.TestCase):
    def test_matched_development_origins_across_horizons_and_regimes(self):
        with sqlite3.connect(":memory:") as db:
            reports = forecast_lab.run_matched_horizons(db)
            populations = []
            for report in reports.values():
                self.assertEqual(report["partition"], "development")
                keys = {(forecast["scenario"], forecast["origin_utc"])
                        for forecast, _, outcome in verified_predictions(db, report["id"])
                        if outcome and outcome["status"] == "resolved"}
                self.assertEqual(set(forecast_lab.SCENARIOS), {scenario for scenario, _ in keys})
                self.assertEqual(report["matched_origins"], len(keys))
                populations.append(keys)
            self.assertTrue(all(keys == populations[0] for keys in populations))
            save_evidence("matched-horizons", reports)


class BrowserTests(unittest.TestCase):
    def test_complete_supervisor_backed_mock_cycle(self):
        bundle, license_path = os.getenv("AQ_LIGHTWEIGHT_BUNDLE"), os.getenv("AQ_LIGHTWEIGHT_LICENSE")
        if not (bundle and license_path and find_spec("playwright") and find_spec("fastapi")):
            if os.getenv("AQ_REQUIRE_BROWSER") == "1":
                self.fail("mandatory browser dependencies unavailable")
            self.skipTest("browser or Terminal dependencies unavailable")
        from playwright.sync_api import expect, sync_playwright

        options = {"channel": os.environ["AQ_PLAYWRIGHT_CHANNEL"]} if os.getenv("AQ_PLAYWRIGHT_CHANNEL") else {}
        reject_proposal = threading.Event()

        def transport(provider, path, secret, body):
            raw = reasoning_response(provider, path, secret, body)
            scoped = json.loads(json.loads(body)["messages"][1]["content"])
            if not reject_proposal.is_set() or "candidate_grid" not in scoped:
                return raw
            reply = json.loads(raw)
            message = reply["choices"][0]["message"]
            proposal = json.loads(message["content"])
            proposal["evidence_ids"] = ["UNTRUSTED_CITATION_FIXTURE"]
            message["content"] = json.dumps(proposal)
            return json.dumps(reply).encode()

        with TemporaryDirectory() as temp, terminal(
                Path(temp), bundle, license_path, transport=transport, output_limits=(1024, 2048)
        ) as (origin, token), \
                sync_playwright() as playwright, playwright.chromium.launch(**options) as browser:
            page = browser.new_page(viewport={"width": 1440, "height": 1000})
            client = Client(origin)
            client.login(token)
            self.assertEqual(Client(origin).call("/orchestrator", {})[0], 401)
            # Login tokens rotate on first use; use the authenticated cookie for this browser context.
            cookie, = [cookie for handler in client.opener.handlers if hasattr(handler, "cookiejar")
                       for cookie in handler.cookiejar]
            page.context.add_cookies([{"name": cookie.name, "value": cookie.value, "url": origin}])
            page.goto(origin)
            page.get_by_role("link", name="Provider Settings").click()
            page.get_by_text("Advanced Settings", exact=True).click()
            expect(page.get_by_label("Council output tokens")).to_have_value("1024")
            expect(page.get_by_label("Proposal output tokens")).to_have_value("2048")
            expect(page.get_by_label("Gateway output limit parameter")).to_have_value("max_tokens")
            page.get_by_role("link", name="Research Orchestrator").click()
            page.get_by_label("Evidence dataset").select_option(research_evidence.DATASET)
            page.get_by_label("Council mode").select_option("configured-external")
            page.get_by_label("Maximum cycles").fill("1")
            page.get_by_label("Request budget").fill("7")
            page.get_by_role("button", name="Start synthetic session").click()
            expect(page.get_by_text("maximum_cycle_count", exact=True)).to_be_visible(timeout=30000)
            expect(page.get_by_role("heading", name="Gateway accounting")).to_be_visible()
            page.get_by_text("Advanced request diagnostics", exact=True).click()
            expect(page.get_by_text("authorized-upstream", exact=True).first).to_be_visible()
            jobs = client.call("/jobs")[1]
            job = next(row for row in jobs if row["spec"]["kind"] == "orchestrator")
            data = poll(lambda: client.call("/orchestrator/" + job["id"])[1],
                        lambda state: state["job"]["state"] == "completed")
            phases = {row["stage"]: row for row in data["trace"]}
            self.assertEqual(phases["terminal"]["output"]["completed_cycles"], 1)
            self.assertEqual(phases["council"]["output"]["mode"], "external-mock")
            self.assertEqual(phases["council"]["output"]["usage"]["reported_tokens"], 12026)
            self.assertEqual(phases["council"]["output"]["usage"]["charged_tokens"], 12026)
            self.assertEqual(len(data["broker_accounting"]), len(orchestrator.ROLES))
            self.assertTrue(all(row["usage_state"] == "reconciled" for row in data["broker_accounting"]))
            self.assertEqual([row["reasoning_tokens"] for row in data["broker_accounting"]],
                             [468, 468, 468, 468, 650, 468, 468])
            charged = 0
            peaks = []
            for row in data["broker_accounting"]:
                self.assertLessEqual(row["reported_tokens"], row["reserved_tokens"])
                self.assertEqual(row["reserved_tokens"] - row["estimated_tokens"], 1024)
                peaks.append(charged + row["reserved_tokens"])
                charged += row["charged_tokens"]
            self.assertLessEqual(max(peaks), SPEC["token_budget"])
            save_evidence("compatibility-budget", {"budget": SPEC["token_budget"], "peaks": peaks,
                                                   "charged": charged, "rows": data["broker_accounting"]})
            proposal = phases["proposal"]["output"]
            council = phases["council"]["output"]
            self.assertEqual(proposal["parameters"], council["candidates"][1])
            self.assertNotEqual(proposal["parameters"], council["candidates"][0])
            self.assertEqual(proposal["advisory"]["reasoning"], council["opinions"][4]["summary"])
            self.assertEqual(proposal["selection_provenance"], {
                "contract": "candidate-selection-v1", "provider": "mock-a", "model": "authorized-upstream",
                "cited_evidence": council["evidence"][:1],
            })
            self.assertEqual(phases["validation"]["status"], "completed")
            self.assertEqual(phases["experiment"]["status"], "completed")
            self.assertEqual(phases["reflection"]["status"], "completed")
            save_evidence("complete-cycle", data)
            for label, width, height in (("desktop", 1440, 1000), ("mobile", 390, 844)):
                page.set_viewport_size({"width": width, "height": height})
                self.assertTrue(page.evaluate("document.documentElement.scrollWidth <= innerWidth"))
                if output := os.getenv("AQ_M27_SCREENSHOTS"):
                    folder = Path(output)
                    folder.mkdir(parents=True, exist_ok=True)
                    page.screenshot(path=folder / f"gateway-{label}.png", full_page=True)
            prior = page.get_by_label("Reuse verified source session")
            expect(prior.locator(f'option[value="{job["id"]}"]')).to_have_count(1)
            prior.select_option(job["id"])
            page.get_by_label("Council mode").select_option("deterministic")
            page.get_by_role("button", name="Start synthetic session").click()
            expect(page.get_by_role("heading", name="Reused development memory")).to_be_visible(timeout=30000)
            expect(page.get_by_text("maximum_cycle_count", exact=True)).to_be_visible(timeout=30000)
            reuse_job = next(row for row in client.call("/jobs")[1] if row["id"] != job["id"])
            reuse = client.call("/orchestrator/" + reuse_job["id"])[1]
            council = next(row["output"] for row in reuse["trace"] if row["stage"] == "council")
            self.assertEqual(council["reused_memory"][0]["source_session"], job["id"])
            save_evidence("memory-reuse", reuse)

            reject_proposal.set()
            page.get_by_label("Reuse verified source session").select_option("")
            page.get_by_label("Research objective").fill("Reject an unsupported citation")
            page.get_by_label("Council mode").select_option("configured-external")
            page.get_by_role("button", name="Start synthetic session").click()
            diagnostic = page.get_by_role("table").filter(has_text="unknown_reference")
            expect(diagnostic.get_by_text("evidence_ids", exact=True)).to_be_visible(timeout=30000)
            expect(diagnostic.get_by_text("ChallengerProposer", exact=True)).to_be_visible()
            self.assertNotIn("UNTRUSTED_CITATION_FIXTURE", page.locator("body").inner_text())
            stopped = next(row for row in client.call("/jobs")[1] if row["id"] not in (job["id"], reuse_job["id"]))
            stopped_data = client.call("/orchestrator/" + stopped["id"])[1]
            self.assertFalse(any(row["stage"] in ("proposal", "validation", "experiment")
                                 for row in stopped_data["trace"]))
            self.assertEqual(len(stopped_data["broker_accounting"]), 5)
            failed = next(row["output"] for row in stopped_data["trace"] if row["stage"] == "council")
            self.assertEqual(failed["attempts"][-1]["proposal_validation"],
                             {"field": "evidence_ids", "issue": "unknown_reference"})
            save_evidence("browser-proposal-rejection", failed["attempts"][-1])
