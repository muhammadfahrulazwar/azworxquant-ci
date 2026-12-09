"""Tests for V6.1 Mission 11 — Secure AI Activation, Provenance & Local Application."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

from azworxquant.v6.ai_provider import (
    APPROVED_SYNTHETIC_FIXTURE_HASHES,
    AIProviderConfig,
    UniversalAIProvider,
    sanitize_context,
)
from azworxquant.v6.learning import run_structured_council
from azworxquant.v6.runtime import build_fixture_ledger
from tests.test_v6_mission08 import _sample_record


class _NoUsageHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def do_POST(self):
        content = json.dumps({
            "summary": "Safe response",
            "limits_mutable": False,
            "cited_episode_ids": [],
        })
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps({"choices": [{"message": {"content": content}}]}).encode())


class _HallucinatedRefHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def do_POST(self):
        content = json.dumps({
            "summary": "Bad ref",
            "limits_mutable": False,
            "cited_episode_ids": ["nonexistent-episode-id"],
        })
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps({"choices": [{"message": {"content": content}}]}).encode())


class TestMission11(unittest.TestCase):
    def test_sanitize_context_requires_explicit_approved_synthetic_provenance(self) -> None:
        _, rec = _sample_record(status="unvalidated")
        approved_sha = next(iter(APPROVED_SYNTHETIC_FIXTURE_HASHES))

        # Default (missing synthetic_authorized / provenance_source / approved hash) MUST fail
        with self.assertRaises(ValueError):
            sanitize_context({"strategy": "S1", "dataset": approved_sha, "record": rec})

        # Unapproved dataset hash MUST fail even if synthetic_authorized=True
        with self.assertRaises(ValueError):
            sanitize_context({
                "strategy": "S1",
                "dataset": "f" * 64,
                "synthetic_authorized": True,
                "provenance_source": "approved-synthetic-fixture",
                "record": rec,
            })

        ok = sanitize_context({
            "strategy": "S1",
            "dataset": approved_sha,
            "synthetic_authorized": True,
            "provenance_source": "approved-synthetic-fixture",
            "record": rec,
            "prior_episodes": [],
        })
        self.assertEqual(ok["dataset"], approved_sha)

    def test_conservative_token_reservation_when_usage_missing_and_hallucinated_ref(self) -> None:
        approved_sha = next(iter(APPROVED_SYNTHETIC_FIXTURE_HASHES))
        _, rec = _sample_record(status="unvalidated", dataset=approved_sha)
        ctx = {
            "strategy": "S1",
            "dataset": approved_sha,
            "synthetic_authorized": True,
            "provenance_source": "approved-synthetic-fixture",
            "record": rec,
            "prior_episodes": [],
        }

        s1 = ThreadingHTTPServer(("127.0.0.1", 0), _NoUsageHandler)
        t1 = threading.Thread(target=s1.serve_forever, daemon=True)
        t1.start()
        try:
            cfg = AIProviderConfig(
                api_base_url=f"http://127.0.0.1:{s1.server_port}/v1",
                default_model="mock-free",
                allowed_models=["mock-free"],
                free_models=["mock-free"],
                max_output_tokens=100,
                max_total_tokens=600,
                external_inference_enabled=True,
            )
            prov = UniversalAIProvider(cfg)
            op1 = prov.synthesize("MacroAnalyst", ctx)
            self.assertEqual(op1["execution_mode"], "external-ai")
            self.assertGreaterEqual(prov.tokens_used, 100)
            # Second call cannot reserve another ~160+ tokens within 220 budget
            op2 = prov.synthesize("MacroAnalyst", ctx)
            self.assertEqual(op2["fallback_reason"], "token_budget_exhausted")
        finally:
            s1.shutdown()
            s1.server_close()

        s2 = ThreadingHTTPServer(("127.0.0.1", 0), _HallucinatedRefHandler)
        t2 = threading.Thread(target=s2.serve_forever, daemon=True)
        t2.start()
        try:
            cfg2 = AIProviderConfig(
                api_base_url=f"http://127.0.0.1:{s2.server_port}/v1",
                default_model="mock-free",
                allowed_models=["mock-free"],
                free_models=["mock-free"],
                external_inference_enabled=True,
                max_retries=0,
            )
            prov2 = UniversalAIProvider(cfg2)
            op_bad = prov2.synthesize("MacroAnalyst", ctx)
            self.assertEqual(op_bad["execution_mode"], "deterministic-fallback")
            self.assertIn("unverified_episode_reference", op_bad["fallback_reason"])
        finally:
            s2.shutdown()
            s2.server_close()

    def test_holdout_metrics_stripped_from_council_provider_context(self) -> None:
        class _SpyProvider:
            provider_id = "spy-v1"
            seen_contexts: list[dict] = []

            def synthesize(self, role: str, context: dict) -> dict:
                self.seen_contexts.append(context)
                return {
                    "role": role,
                    "provider": self.provider_id,
                    "execution_mode": "deterministic-fallback",
                    "summary": "ok",
                    "prior_episode_count": 0,
                    "limits_mutable": False,
                }

        with tempfile.TemporaryDirectory() as tmp:
            mem = Path(tmp) / "mem.sqlite"
            exp_id, rec = _sample_record(strategy="S1", status="unvalidated", net_pnl="123.45")
            spy = _SpyProvider()
            run_structured_council(mem, exp_id, rec, provider=spy)
            self.assertEqual(len(spy.seen_contexts), 7)
            self.assertNotIn("evaluate", spy.seen_contexts[0]["record"])

    def test_explicit_nautilus_engine_fails_closed_when_absent_and_launcher_exists(self) -> None:
        self.assertTrue(Path("tools/launch_operator.ps1").exists())
        with tempfile.TemporaryDirectory() as tmp:
            ledger = Path(tmp) / "ledger.sqlite"
            with patch("importlib.util.find_spec", return_value=None):
                with self.assertRaises(RuntimeError):
                    build_fixture_ledger(ledger, engine_mode="nautilus")


if __name__ == "__main__":
    unittest.main()
