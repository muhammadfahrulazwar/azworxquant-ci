"""Mission 15 gateway contracts, budget, isolation and offline council tests."""

from concurrent.futures import ThreadPoolExecutor
import copy
import json
import os
from pathlib import Path
import socket
import sqlite3
import tempfile
import threading
import unittest
from unittest.mock import patch
from urllib.parse import urlunsplit

from azworxquant.v6.ai_gateway import (
    AIGateway, AttemptError, DecisionResult, http_transport, parse_registry,
)
from azworxquant.v6.ai_provider import APPROVED_SYNTHETIC_FIXTURE_HASHES, load_ai_config
from azworxquant.v6.prediction import evaluate
from azworxquant.v6.runtime import _build_provider_from_args
from tools.run_mission15_gateway import run_demo

ROOT = Path(__file__).resolve().parents[1]
EXAMPLE = ROOT / "configs" / "ai_gateway.example.json"
KEYS = {"AZWORX_CUSTOM_A_API_KEY": "test-fake-a-secret", "AZWORX_CUSTOM_B_API_KEY": "test-fake-b-secret"}
DATASET = sorted(APPROVED_SYNTHETIC_FIXTURE_HASHES)[0]
EVIDENCE = {"partition": "development", "approved_synthetic_observation": True, "bars_count": 4, "structure_summary": {"total": 2},
            "fills_count": 0, "orders_denied_count": 0}


def configuration():
    raw = json.loads(EXAMPLE.read_text())
    raw["mode"] = "free-only"
    for provider in raw["providers"]:
        provider["enabled"] = True
        provider["models"][provider["default_model"]]["tier"] = "free"
    return raw


def reply(model, *, tokens=120, content=None):
    if content is None:
        content = '{"summary":"Synthetic research only","limits_mutable":false}'
    return json.dumps({"model": model, "choices": [{"finish_reason": "stop", "message": {"content": content}}],
                       "usage": {"total_tokens": tokens}}).encode()


class GatewayTests(unittest.TestCase):
    def setUp(self):
        patcher = patch.dict(os.environ, KEYS)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.raw = configuration()
        self.calls = []

    def transport(self, profile, path, key, data):
        self.calls.append((profile.id, profile.api_base_url, path, key, data))
        return reply(json.loads(data)["model"])

    def gateway(self, transport=None, *, paid=False):
        return AIGateway(parse_registry(self.raw), transport=transport or self.transport, paid_authorized=paid)

    def context(self, gateway, exp="a" * 64):
        gateway.register_development_observation(exp, DATASET, EVIDENCE)
        return {"experiment_id": exp, "dataset": DATASET, "synthetic_authorized": True,
                "provenance_source": "approved-synthetic-fixture", "prior_episodes": [],
                "strategy": "S1", "status": "unvalidated",
                "record": {"observe": {}, "evaluate": {"private": "/fixture-only/holdout.csv"}}}

    def test_registry_is_immutable_and_legacy_config_loads(self):
        legacy = ROOT / "configs" / "ai_provider.example.json"
        self.assertEqual(load_ai_config(legacy).provider_name, "9router")
        self.assertEqual(_build_provider_from_args(legacy).config.provider_name, "9router")
        self.assertIsInstance(_build_provider_from_args(EXAMPLE), AIGateway)
        registry = parse_registry(self.raw)
        for mapping in (registry.providers, registry.routes, registry.providers["custom_gateway_a"].models):
            with self.assertRaises(TypeError):
                mapping["new"] = 1
        self.raw["providers"][0]["models"].clear()
        self.assertIn("example/model-a", registry.providers["custom_gateway_a"].models)

    def test_invalid_configuration_is_rejected(self):
        for key, value in [
            ("api_base_url", urlunsplit(("https", "@".join(("fixture-user", "public.com")), "/v1", "", ""))),
            ("api_base_url", "https://api.example.invalid/v1?key=secret"),
            ("api_base_url", "https://api.example.invalid/v1#key"),
            ("api_base_url", "https://127.1/v1"),
            ("api_base_url", "https://169.254.169.254/v1"),
            ("api_base_url", "https://[::ffff:127.0.0.1]/v1"),
            ("api_base_url", "http://api.example.invalid/v1"),
            ("chat_path", "//other.example.invalid/chat"),
            ("chat_path", "/%2e%2e/models"),
            ("protocol", "openai-responses"),
            ("capabilities", ["chat", "forecast"]),
            ("authentication", "arbitrary-key"),
            ("max_retries", True),
            ("timeout_seconds", float("inf")),
            ("non_loopback_approved", False),
        ]:
            cfg = copy.deepcopy(self.raw)
            cfg["providers"][0][key] = value
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                parse_registry(cfg)

    def test_routes_reject_unapproved_models_and_loops(self):
        for route in (
            [{"provider": "custom_gateway_a", "model": "unlisted"}],
            [{"provider": "custom_gateway_a"}] * 2,
        ):
            self.raw["routes"]["MacroAnalyst"] = route
            with self.assertRaises(ValueError):
                parse_registry(self.raw)

    def test_separate_origins_and_credentials_private_data_excluded(self):
        gateway = self.gateway()
        context = self.context(gateway)
        for role in gateway.config.routes:
            self.assertEqual(gateway.synthesize(role, context)["execution_mode"], "mock-ai")
        self.assertEqual(len(self.calls), 7)
        for provider, url, path, secret, body in self.calls:
            letter = provider[-1]
            self.assertEqual(url, f"https://gateway-{letter}.example.invalid/v1")
            self.assertEqual(path, "/chat/completions")
            self.assertEqual(secret, KEYS[f"AZWORX_CUSTOM_{letter.upper()}_API_KEY"])
            self.assertEqual(json.loads(body)["model"], f"example/model-{letter}")
            self.assertNotIn(b"holdout", body)
            self.assertNotIn(b"/fixture-only", body)
            self.assertNotIn(secret.encode(), body)

    def test_fabricated_flags_without_verified_runtime_evidence_are_blocked(self):
        gateway = self.gateway()
        context = self.context(gateway)
        context["experiment_id"] = "b" * 64
        self.assertEqual(gateway.synthesize("MacroAnalyst", context)["fallback_reason"],
                         "private_evidence_blocked")
        self.assertFalse(self.calls)

    def test_discovery_intersects_allowlist_and_manual_models_work(self):
        self.raw["providers"][0]["models_path"] = "/models"

        def transport(profile, path, key, body):
            if path == "/models":
                return b'{"data":[{"id":"unexpected-new-model"}]}'
            return self.transport(profile, path, key, body)

        gateway = self.gateway(transport)
        self.assertEqual(gateway.discover_models()["providers"]["custom_gateway_a"]["models"], [])
        context = self.context(gateway)
        self.assertEqual(gateway.synthesize("MacroAnalyst", context)["fallback_reason"],
                         "model_availability_unverified")
        self.assertEqual(gateway.synthesize("StructureAnalyst", context)["execution_mode"], "mock-ai")

    def test_atomic_budget_and_overage(self):
        self.raw["limits"]["requests"] = 2
        gateway = self.gateway()
        context = self.context(gateway)
        with ThreadPoolExecutor(max_workers=7) as pool:
            list(pool.map(lambda role: gateway.synthesize(role, context), gateway.config.routes))
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(gateway.usage_report()["session"]["attempts"], 2)
        gateway = self.gateway(lambda p, path, key, body: reply(p.default_model, tokens=5000))
        context = self.context(gateway)
        self.assertEqual(gateway.synthesize("MacroAnalyst", context)["execution_mode"], "mock-ai")
        self.assertTrue(gateway.usage_report()["session"]["overage"])
        self.assertEqual(gateway.synthesize("StructureAnalyst", context)["fallback_reason"], "budget_exhausted")

    def test_paid_budget_is_atomic_and_needs_runtime_permission(self):
        self.raw["mode"] = "budget-controlled"
        self.raw["limits"]["spend_nano_usd"] = 100
        for p in self.raw["providers"]:
            p["limits"]["spend_nano_usd"] = 100
            p["models"][p["default_model"]] = {"tier": "paid", "fixed_nano_usd": 100}
        gateway = self.gateway()
        self.assertEqual(gateway.synthesize("MacroAnalyst", self.context(gateway))["fallback_reason"],
                         "paid_usage_blocked")
        gateway = self.gateway(paid=True)
        context = self.context(gateway)
        with ThreadPoolExecutor(max_workers=7) as pool:
            list(pool.map(lambda role: gateway.synthesize(role, context), gateway.config.routes))
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(gateway.usage_report()["session"]["remaining_nano_usd"], 0)

    def test_unknown_invalid_and_subscription_pricing(self):
        profile = self.raw["providers"][0]
        profile["models"][profile["default_model"]] = {"tier": "unknown"}
        gateway = self.gateway()
        self.assertEqual(gateway.synthesize("MacroAnalyst", self.context(gateway))["fallback_reason"], "unknown_pricing")
        for price in (-1, float("nan"), "0", True):
            profile["models"][profile["default_model"]] = {"tier": "paid", "fixed_nano_usd": price}
            with self.assertRaises(ValueError):
                parse_registry(self.raw)
        self.raw["mode"] = "subscription-allowed"
        profile["models"][profile["default_model"]] = {"tier": "subscription", "subscription_requests": 1}
        gateway = self.gateway()
        context = self.context(gateway)
        gateway.synthesize("MacroAnalyst", context)
        self.assertEqual(gateway.synthesize("PredictionAnalyst", context)["fallback_reason"], "subscription_exhausted")

    def test_retries_and_fallback_only_after_transient_same_tier(self):
        self.raw["providers"][0]["max_retries"] = 1
        self.raw["routes"]["MacroAnalyst"].append({"provider": "custom_gateway_b"})
        for failure, attempts, mode in [
            ("timeout", 3, "mock-ai"),
            ("authentication_failed", 1, "deterministic-fallback"),
            ("http_400", 1, "deterministic-fallback"),
        ]:
            def transport(profile, path, key, body):
                if profile.id == "custom_gateway_a":
                    raise AttemptError(failure)
                return self.transport(profile, path, key, body)
            gateway = self.gateway(transport)
            context = self.context(gateway)
            self.assertEqual(gateway.synthesize("MacroAnalyst", context)["execution_mode"], mode)
            report = gateway.usage_report()
            self.assertEqual(report["session"]["attempts"], attempts)
            self.assertGreater(report["session"]["charged_tokens"], 0)
        profile = self.raw["providers"][1]
        profile["models"][profile["default_model"]] = {"tier": "paid", "fixed_nano_usd": 1}
        gateway = self.gateway(lambda *args: (_ for _ in ()).throw(AttemptError("timeout")))
        self.assertEqual(gateway.synthesize("MacroAnalyst", self.context(gateway))["fallback_reason"],
                         "fallback_billing_tier_mismatch")

    def test_response_size_identity_schema_and_usage_are_checked(self):
        cases = [
            (b"x" * 65537, "response_too_large"),
            (reply("wrong-model"), "response_unexpected_model"),
            (reply("example/model-a", content='{"summary":2,"limits_mutable":false}'), "response_invalid_schema"),
            (reply("example/model-a", content='{"summary":"ok","limits_mutable":true}'), "response_invalid_schema"),
            (reply("example/model-a", tokens=True), "invalid_usage"),
            (reply("example/model-a", content='{"summary":"test-fake-a-secret","limits_mutable":false}'),
             "credential_in_response"),
        ]
        for response, reason in cases:
            with self.subTest(reason=reason):
                gateway = self.gateway(lambda *args: response)
                result = gateway.synthesize("MacroAnalyst", self.context(gateway))
                self.assertEqual(result["fallback_reason"], reason)
                self.assertNotIn(KEYS["AZWORX_CUSTOM_A_API_KEY"], json.dumps(gateway.usage_report()))

    def test_concurrent_duplicates_are_coalesced_and_cache_is_session_bound(self):
        started, release = threading.Event(), threading.Event()

        def transport(*args):
            started.set()
            if not release.wait(5):
                raise TimeoutError
            return self.transport(*args)

        gateway = self.gateway(transport)
        context = self.context(gateway)
        with ThreadPoolExecutor(max_workers=4) as pool:
            futures = [pool.submit(gateway.synthesize, "MacroAnalyst", context) for _ in range(4)]
            try:
                self.assertTrue(started.wait(5))
            finally:
                release.set()
        self.assertEqual(sorted(f.result()["execution_mode"] for f in futures), ["cached"] * 3 + ["mock-ai"])
        self.assertEqual(len(self.calls), 1)
        another = self.gateway()
        self.assertNotEqual(another.cache_binding, gateway.cache_binding)
        self.assertEqual(another.synthesize("MacroAnalyst", self.context(another))["execution_mode"], "mock-ai")

    def test_embedding_and_decision_contracts(self):
        profile = self.raw["providers"][0]
        profile["capabilities"] += ["embedding", "decision"]
        profile["embedding_dimensions"] = 2

        def transport(p, path, key, body):
            data = json.loads(body)
            if path == "/embeddings":
                self.assertEqual(data["dimensions"], 2)
                return json.dumps({"model": data["model"], "data": [{"index": 0, "embedding": [0, 1]}]}).encode()
            return reply(data["model"], content='{"decision":"needs_review"}')

        gateway = self.gateway(transport)
        context = self.context(gateway)
        self.assertEqual(gateway.embed(profile["id"], context).values, (0, 1))
        self.assertEqual(gateway.decide(profile["id"], context), DecisionResult(profile["default_model"], "needs_review"))
        for values in ("[1]", "[1,NaN]", "[1,1e999]", "[true,1]"):
            response = ('{"model":"example/model-a","data":[{"index":0,"embedding":' + values + '}]}').encode()
            gateway = self.gateway(lambda *args: response)
            with self.assertRaisesRegex(AttemptError, "invalid_response"):
                gateway.embed(profile["id"], self.context(gateway))

    def test_documented_system_one_choice(self):
        self.raw["providers"].append({
            **self.raw["providers"][0], "id": "go_decisions", "display_name": "Go Decisions",
            "api_key_env_var": "AQ_TEST_GO_KEY", "protocol": "opencode-go-system-one",
            "capabilities": ["decision"], "api_base_url": "https://opencode.ai/inference/go/systemone/v1",
            "subscription_overages_disabled": True,
            "chat_path": "/systemone", "default_model": "jev-1.14",
            "models": {"jev-1.14": {"tier": "subscription", "subscription_requests": 2}},
        })
        self.raw["mode"] = "subscription-allowed"
        def transport(profile, path, key, body):
            if path == "/inference/go/v1/usage":
                return json.dumps({"usage": {name: {"status": "ok", "percent": 10,
                    "resetsAt": "2099-12-01T00:00:00Z"} for name in ("rolling", "weekly", "monthly")}}).encode()
            self.assertEqual(profile.id, "go_decisions")
            self.assertEqual(path, "/systemone")
            self.assertEqual(key, "fake-go-decision-key")
            request = json.loads(body)
            self.assertEqual(request["questions"]["research_review"]["type"], "choice")
            self.assertEqual(request["model"], "jev-1.14")
            return json.dumps({
                "model": "jev-1.14.0",
                "answers": {"research_review": {"type": "choice", "choice": "abstain",
                             "confidence": 0.8, "probabilities": {"needs_review": 0.1, "abstain": 0.9}}},
                "usage": {"input_tokens": 210, "output_tokens": 34},
            }).encode()

        with patch.dict(os.environ, {"AQ_TEST_GO_KEY": "fake-go-decision-key"}):
            gateway = self.gateway(transport)
            context = self.context(gateway)
            self.assertEqual(gateway.fetch_provider_usage("go_decisions")["status"], "available")
            self.assertEqual(gateway.decide("go_decisions", context), DecisionResult("jev-1.14.0", "abstain"))
            self.assertEqual(gateway.usage_report()["session"]["reported_tokens"], 244)
            response = transport(gateway.config.providers["go_decisions"], "/systemone",
                                 "fake-go-decision-key",
                                 b'{"model":"jev-1.14","questions":{"research_review":{"type":"choice"}}}')
            def wrong_identity(profile, path, key, body):
                if body is None:
                    return transport(profile, path, key, body)
                return response.replace(b"jev-1.14.0", b"unknown-model")

            bad_gateway = self.gateway(wrong_identity)
            bad_gateway.fetch_provider_usage("go_decisions")
            with self.assertRaisesRegex(AttemptError, "invalid_response"):
                bad_gateway.decide("go_decisions", self.context(bad_gateway))

    def test_invalid_forecast_does_not_enter_journal(self):
        from contextlib import closing
        from datetime import datetime, timedelta, timezone

        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        bars = [{"start": (start + timedelta(minutes=i)).isoformat(),
                 "available_at": (start + timedelta(minutes=i + 1)).isoformat(),
                 "close": "10.0"} for i in range(3)]
        for invalid in ([float("nan")], [True], ["10"], [1, 2]):
            with closing(sqlite3.connect(":memory:")) as db, self.assertRaises(ValueError):
                evaluate(bars, db, "synthetic-run", lambda *_: invalid, window=2)

    def test_transport_blocks_redirect_and_private_dns(self):
        profile = parse_registry(self.raw).providers["custom_gateway_a"]
        with patch("http.client.HTTPSConnection") as connection:
            instance = connection.return_value
            instance.getresponse.return_value.status = 302
            with self.assertRaisesRegex(AttemptError, "redirect_blocked"):
                http_transport(profile, profile.chat_path, "fake", b"{}")
            self.assertEqual(instance.request.call_count, 1)
            with patch("socket.getaddrinfo", return_value=[
                (socket.AF_INET, socket.SOCK_STREAM, 0, "", ("169.254.169.254", 443)),
            ]), patch("socket.create_connection") as connect:
                with self.assertRaisesRegex(AttemptError, "network_destination_blocked"):
                    instance._create_connection(("gateway-a.example.invalid", 443), 1)
                connect.assert_not_called()

    def test_offline_seven_role_demo(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = run_demo(Path(tmp))
            self.assertEqual(result["cycles"][0]["execution_mode_counts"]["mock-ai"], 7)
            self.assertEqual(result["provider_usage"]["session"]["successful"], 7)
            self.assertFalse(result["provider_config"]["external_inference_succeeded"])
            self.assertNotIn("MOCK-ONLY-CREDENTIAL", json.dumps(result))


class GatewayBrowserTests(unittest.TestCase):
    def test_gateway_dashboard(self):
        bundle, license_path = map(os.environ.get, ("AQ_LIGHTWEIGHT_BUNDLE", "AQ_LIGHTWEIGHT_LICENSE"))
        if not bundle or not license_path:
            if os.environ.get("AQ_REQUIRE_BROWSER") == "1":
                self.fail("missing verified chart bundle and license")
            self.skipTest("verified chart bundle and license required")
        from playwright.sync_api import sync_playwright
        from tests.v6_browser_fixture import generated_page

        with tempfile.TemporaryDirectory() as tmp, sync_playwright() as playwright:
            root = Path(tmp)
            run_demo(root, bundle=Path(bundle).read_bytes(), license_text=Path(license_path).read_bytes())
            with playwright.chromium.launch(**({"channel": os.environ["AQ_PLAYWRIGHT_CHANNEL"]} if os.environ.get("AQ_PLAYWRIGHT_CHANNEL") else {})) as browser:
                page = browser.new_page()
                errors = []
                page.on("pageerror", lambda error: errors.append(str(error)))
                with generated_page(root / "dashboard.html") as url:
                    page.goto(url)
                page.locator("html[data-ready=true]").wait_for(state="attached")
                self.assertTrue(page.locator("#ai-gateway").is_visible())
                self.assertEqual(page.locator("#gateway-providers tr").count(), 2)
                self.assertEqual(page.locator("#gateway-events tr").count(), 7)
                self.assertEqual(page.locator("#operator-roles tr").count(), 7)
                self.assertIn("mock-ai", page.locator("#gateway-session").inner_text())
                self.assertNotIn("MOCK-ONLY-CREDENTIAL", page.content())
                self.assertEqual(errors, [])
                screenshot_path = os.environ.get("AQ_GATEWAY_TEST_SCREENSHOT")
                if screenshot_path:
                    page.locator("#ai-gateway").screenshot(path=screenshot_path)
