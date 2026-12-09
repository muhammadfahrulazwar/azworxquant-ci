"""Tests for V6.1 Mission 12 — Activation Security, Provider Binding & Nonzero Connection Exit."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest

from azworxquant.v6.ai_provider import (
    APPROVED_SYNTHETIC_FIXTURE_HASHES,
    AIProviderConfig,
    UniversalAIProvider,
    sanitize_context,
)
from azworxquant.v6.learning import run_structured_council
from tests.test_v6_mission08 import _sample_record


class _TimeoutThenOkHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def do_POST(self):
        time.sleep(0.25)
        try:
            self.send_response(200)
            self.end_headers()
        except OSError:
            pass


class TestMission12(unittest.TestCase):
    def test_cannot_disable_synthetic_only_boundary_and_excludes_private_ids(self) -> None:
        with self.assertRaises(ValueError):
            AIProviderConfig(authorized_synthetic_only=False)

        approved_sha = next(iter(APPROVED_SYNTHETIC_FIXTURE_HASHES))
        _, rec = _sample_record(status="unvalidated", dataset=approved_sha)
        with self.assertRaises(ValueError):
            sanitize_context(
                {
                    "strategy": "S1",
                    "dataset": approved_sha,
                    "synthetic_authorized": True,
                    "provenance_source": "approved-synthetic-fixture",
                    "record": rec,
                },
                authorized_synthetic_only=False,
            )

        out = sanitize_context({
            "strategy": "S1",
            "dataset": approved_sha,
            "synthetic_authorized": True,
            "provenance_source": "approved-synthetic-fixture",
            "record": rec,
            "prior_episodes": [{"episode_id": "secret-ep-id-123", "regime_tag": "synthetic-or-insufficient-evidence"}],
        })
        self.assertNotIn("prior_episode_ids", out)
        self.assertNotIn("observation_run", out)
        self.assertNotIn("secret-ep-id-123", json.dumps(out))
        self.assertEqual(out["prior_episode_count"], 1)

    def test_timeout_consumes_reserved_token_budget(self) -> None:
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

        srv = ThreadingHTTPServer(("127.0.0.1", 0), _TimeoutThenOkHandler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            cfg = AIProviderConfig(
                api_base_url=f"http://127.0.0.1:{srv.server_port}/v1",
                default_model="mock-free",
                allowed_models=["mock-free"],
                free_models=["mock-free"],
                max_output_tokens=100,
                max_total_tokens=600,
                timeout_seconds=0.05,
                max_retries=0,
                external_inference_enabled=True,
            )
            prov = UniversalAIProvider(cfg)
            op1 = prov.synthesize("MacroAnalyst", ctx)
            self.assertEqual(op1["fallback_reason"], "timeout")
            self.assertGreater(prov.tokens_used, 100)
            op2 = prov.synthesize("MacroAnalyst", ctx)
            self.assertEqual(op2["fallback_reason"], "token_budget_exhausted")
        finally:
            srv.shutdown()
            srv.server_close()

    def test_cached_council_bound_to_provider_and_model_config(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            mem = Path(tmp) / "mem.sqlite"
            exp_id, rec = _sample_record(strategy="S1", status="unvalidated")

            p1 = UniversalAIProvider(AIProviderConfig(provider_name="9router", default_model="m1"))
            r1 = run_structured_council(mem, exp_id, rec, provider=p1)
            r1_cached = run_structured_council(mem, exp_id, rec, provider=p1)
            self.assertEqual(r1_cached["execution_mode"], "cached")
            self.assertEqual(r1["council_run_id"], r1_cached["council_run_id"])

            p2 = UniversalAIProvider(AIProviderConfig(provider_name="9router", default_model="m2"))
            r2 = run_structured_council(mem, exp_id, rec, provider=p2)
            self.assertNotEqual(r2["execution_mode"], "cached")
            self.assertNotEqual(r2["council_run_id"], r1["council_run_id"])

    def test_failed_connection_check_exits_nonzero(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Path(tmp) / "bad.json"
            cfg.write_text(json.dumps({
                "provider_name": "9router",
                "api_base_url": "http://127.0.0.1:9/v1",
                "timeout_seconds": 0.2,
            }), encoding="utf-8")
            res = subprocess.run(
                [sys.executable, "-m", "azworxquant.v6.runtime", "--provider-config", str(cfg), "--test-connection"],
                capture_output=True, text=True,
            )
            self.assertNotEqual(res.returncode, 0)


if __name__ == "__main__":
    unittest.main()
