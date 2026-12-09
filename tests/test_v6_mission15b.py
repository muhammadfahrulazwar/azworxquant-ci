"""Regression coverage for Mission 15B's provider compatibility and safety controls."""

from concurrent.futures import ThreadPoolExecutor
import json
import os
import unittest
from unittest.mock import patch

from azworxquant.v6.ai_gateway import AIGateway, AttemptError, parse_registry
from tests import test_v6_mission15 as fixtures
from tools.run_mission15b_smoke import run_smoke


class GatewayHardeningTests(unittest.TestCase):
    def setUp(self):
        keys = patch.dict(os.environ, fixtures.KEYS)
        keys.start()
        self.addCleanup(keys.stop)
        self.raw = fixtures.configuration()

    def gateway(self, transport):
        return AIGateway(parse_registry(self.raw), transport=transport)

    def context(self, gateway):
        return fixtures.GatewayTests.context(self, gateway)

    def test_verified_alias_and_custom_prefix(self):
        a = self.raw["providers"][0]
        requested, returned = "oc/deepseek-v4.1-flash-free", "deepseek-v4.1-flash-free"
        a.update(api_base_url="http://localhost:20128/upstream/v1", execution="local",
                 non_loopback_approved=False, chat_path="/my/chat", models_path="/my/models",
                 default_model=requested, models={requested: {"tier": "free"}},
                 model_aliases={requested: returned})

        def transport(profile, path, key, body):
            self.assertEqual(profile.api_base_url, a["api_base_url"])
            if path == "/my/models":
                return json.dumps({"data": [{"id": returned}, {"id": "unapproved"}]}).encode()
            self.assertEqual(path, "/my/chat")
            self.assertEqual(json.loads(body)["model"], requested)
            return fixtures.reply(returned)

        gateway = self.gateway(transport)
        with self.assertRaises(TypeError):
            gateway.config.providers[a["id"]].model_aliases[requested] = "replacement"
        self.assertEqual(gateway.discover_models(a["id"])["providers"][a["id"]]["models"], [requested])
        result = gateway.synthesize("MacroAnalyst", self.context(gateway))
        self.assertEqual((result["requested_model"], result["returned_model"]), (requested, returned))
        event, = gateway.usage_report()["events"]
        self.assertEqual(event["returned_model"], returned)

    def test_alias_is_bound_to_its_requested_model_and_profile(self):
        a, b = self.raw["providers"]
        a["model_aliases"] = {a["default_model"]: "canonical-a"}
        gateway = self.gateway(lambda *_: fixtures.reply("canonical-a"))
        self.assertEqual(gateway.synthesize("StructureAnalyst", self.context(gateway))["fallback_reason"],
                         "response_unexpected_model")
        a["model_aliases"] = {b["default_model"]: "canonical-a"}
        with self.assertRaises(ValueError):
            parse_registry(self.raw)
        a.update(model_aliases={}, api_base_url="https://opencode.ai",
                 chat_path="/inference/go/openai/v1/chat/completions")
        with self.assertRaisesRegex(ValueError, "OpenCode Go application traffic"):
            parse_registry(self.raw)

    def test_shared_key_requires_explicit_boundary_and_matching_origin(self):
        a, b = self.raw["providers"]
        b["api_key_env_var"] = a["api_key_env_var"]
        for p in (a, b):
            p["credential_boundary"] = "same-workspace"
        with self.assertRaisesRegex(ValueError, "same origin"):
            parse_registry(self.raw)
        b["api_base_url"] = a["api_base_url"].replace("/v1", "/other/v2")
        calls = []

        def transport(profile, path, key, body):
            self.assertEqual(key, fixtures.KEYS[a["api_key_env_var"]])
            calls.append(profile.api_base_url)
            return fixtures.reply(profile.default_model)

        gateway = self.gateway(transport)
        context = self.context(gateway)
        for role in ("MacroAnalyst", "StructureAnalyst"):
            self.assertEqual(gateway.synthesize(role, context)["execution_mode"], "mock-ai")
        self.assertEqual(calls, [a["api_base_url"], b["api_base_url"]])
        b["credential_boundary"] = None
        with self.assertRaisesRegex(ValueError, "trust boundary"):
            parse_registry(self.raw)

    def test_duplicate_effective_key_on_another_origin_is_blocked(self):
        a, b = self.raw["providers"]
        with patch.dict(os.environ, {b["api_key_env_var"]: fixtures.KEYS[a["api_key_env_var"]]}):
            gateway = self.gateway(lambda *_: self.fail("credential must not be forwarded"))
            self.assertEqual(gateway.synthesize("MacroAnalyst", self.context(gateway))["fallback_reason"],
                             "credential_reused_across_providers")

    def test_concurrent_model_and_profile_switch_share_subscription(self):
        self.raw["mode"] = "subscription-allowed"
        a, b = self.raw["providers"]
        b["api_base_url"] = a["api_base_url"].replace("/v1", "/other/v2")
        for profile in (a, b):
            profile["models"][profile["default_model"]] = {"tier": "subscription", "subscription_requests": 2}
        a["models"]["vendor/model.second"] = {"tier": "subscription", "subscription_requests": 3}
        self.raw["routes"]["PredictionAnalyst"][0]["model"] = "vendor/model.second"
        gateway = self.gateway(lambda p, path, key, body: fixtures.reply(json.loads(body)["model"]))
        context = self.context(gateway)
        with ThreadPoolExecutor(max_workers=7) as workers:
            results = list(workers.map(lambda role: gateway.synthesize(role, context), gateway.config.routes))
        self.assertEqual(sum(result["execution_mode"] == "mock-ai" for result in results), 2)
        for state in gateway.usage_report()["subscriptions"].values():
            self.assertEqual(state["local_remaining_requests"], 0)

    def test_provider_usage_is_bound_to_go_host_and_untrusted_data_is_filtered(self):
        profile = {**self.raw["providers"][0], "id": "go_embed", "capabilities": ["embedding"],
                   "embedding_dimensions": 2, "api_base_url": "https://opencode.ai/inference/go/openai/v1",
                   "api_key_env_var": "TEST_GO_USAGE_KEY"}
        self.raw["providers"].append(profile)
        meter = {"status": "ok", "percent": 55, "resetsAt": "2099-12-01T00:00:00Z",
                 "ignored": "untrusted user data"}
        report = {"usage": {name: dict(meter) for name in ("rolling", "weekly", "monthly")}}

        def transport(p, path, key, body):
            self.assertEqual((p.api_base_url, path, body), ("https://opencode.ai", "/inference/go/v1/usage", None))
            self.assertEqual(key, "fake-go-usage-key")
            return json.dumps(report).encode()

        with patch.dict(os.environ, {"TEST_GO_USAGE_KEY": "fake-go-usage-key"}):
            gateway = self.gateway(transport)
            result = gateway.fetch_provider_usage(profile["id"])
            self.assertEqual(result["meters"]["monthly"]["remaining_percent"], 45)
            self.assertNotIn("untrusted", json.dumps(result))
            report["usage"]["weekly"]["percent"] = True
            self.assertEqual(gateway.fetch_provider_usage(profile["id"])["status"], "unavailable")

    def test_go_exhaustion_blocks_attempt_before_transport(self):
        self.raw["mode"] = "subscription-allowed"
        profile = {**self.raw["providers"][0], "id": "go_embed", "capabilities": ["embedding"],
                   "embedding_dimensions": 2, "api_base_url": "https://opencode.ai/inference/go/openai/v1",
                   "api_key_env_var": "TEST_GO_USAGE_KEY", "subscription_overages_disabled": True}
        profile["models"] = {profile["default_model"]: {"tier": "subscription", "subscription_requests": 2}}
        self.raw["providers"].append(profile)

        def transport(p, path, key, body):
            self.assertIsNone(body)
            return json.dumps({"usage": {name: {
                "status": "rate-limited", "percent": 100, "resetsAt": "2099-12-01T00:00:00Z",
            } for name in ("rolling", "weekly", "monthly")}}).encode()

        with patch.dict(os.environ, {"TEST_GO_USAGE_KEY": "fake-go-usage-key"}):
            gateway = self.gateway(transport)
            context = self.context(gateway)
            with self.assertRaisesRegex(AttemptError, "provider_allowance_unavailable"):
                gateway.embed(profile["id"], context)
            gateway.fetch_provider_usage(profile["id"])
            with self.assertRaisesRegex(AttemptError, "provider_allowance_exhausted"):
                gateway.embed(profile["id"], context)
            self.assertEqual(gateway.usage_report()["session"]["attempts"], 0)

    def test_role_payloads_use_only_fixed_typed_fields(self):
        payloads = {}

        def transport(p, path, key, body):
            data = json.loads(body)
            role = data["messages"][0]["content"].split("Role: ")[1].split(".")[0]
            payloads[role] = json.loads(data["messages"][1]["content"])
            return fixtures.reply(p.default_model)

        gateway = self.gateway(transport)
        evidence = {**fixtures.EVIDENCE,
                    "price_range": {"first_close": "1920.01", "last_close": "1921.25"},
                    "structure_summary": {"total": 2, "by_kind": {"bos": 1, "/private/path": 2}},
                    "dev_metrics": {"rejections": 1, "drawdown_usd": "12.25", "holdout": "secret"}}
        gateway.register_development_observation("a"*64, fixtures.DATASET, evidence)
        context = {"experiment_id": "a"*64, "dataset": fixtures.DATASET, "synthetic_authorized": True,
                   "provenance_source": "approved-synthetic-fixture", "prior_episodes": []}
        for role in gateway.config.routes:
            gateway.synthesize(role, context)
        self.assertEqual(payloads["MacroAnalyst"]["first_close_cents"], 192001)
        self.assertEqual(payloads["PredictionAnalyst"]["last_close_baseline_cents"], 192125)
        self.assertEqual(payloads["StructureAnalyst"]["by_kind"]["bos"], 1)
        self.assertEqual(payloads["RiskReviewer"]["drawdown_cents"], 1225)
        self.assertNotIn("first_close_cents", payloads["RiskReviewer"])
        self.assertNotIn("holdout", json.dumps(payloads))
        self.assertNotIn("/private/path", json.dumps(payloads))

    def test_smoke_requires_both_permissions_and_never_retries_or_falls_back(self):
        a = self.raw["providers"][0]
        a["max_retries"] = 3
        self.raw["routes"]["MacroAnalyst"].append({"provider": "custom_gateway_b"})
        calls = []

        def failing(p, path, key, body):
            calls.append(p.id)
            raise AttemptError("timeout")

        gateway = self.gateway(failing)
        for endpoint, cost in ((True, False), (False, True)):
            with self.assertRaisesRegex(AttemptError, "authorization_required"):
                run_smoke(gateway, a["id"], a["default_model"], endpoint_authorized=endpoint, cost_authorized=cost)
        self.assertEqual(calls, [])
        with self.assertRaisesRegex(AttemptError, "timeout"):
            run_smoke(gateway, a["id"], a["default_model"], endpoint_authorized=True, cost_authorized=True)
        self.assertEqual(calls, [a["id"]])

    def test_smoke_returns_bounded_operational_metadata(self):
        provider = self.raw["providers"][1]
        requested = provider["default_model"]
        provider["model_aliases"] = {requested: "canonical-b"}
        gateway = self.gateway(lambda *_: fixtures.reply("canonical-b"))
        report = run_smoke(gateway, provider["id"], requested, endpoint_authorized=True, cost_authorized=True)
        self.assertEqual(report["requested_model"], requested)
        self.assertEqual(report["returned_model"], "canonical-b")
        self.assertEqual(report["finish_reason"], "stop")
        self.assertEqual(report["reported_tokens"], 120)
        self.assertEqual(report["estimated_nano_usd"], 0)
        self.assertEqual(report["execution_mode"], "mock-ai")
        self.assertNotIn(fixtures.KEYS[provider["api_key_env_var"]], json.dumps(report))
