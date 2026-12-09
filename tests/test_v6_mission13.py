"""Tests for V6.1 Mission 13 — Audit Hardening, Token Accounting & HistData Recovery."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch
import zipfile

from azworxquant.v6.ai_provider import (
    APPROVED_SYNTHETIC_FIXTURE_HASHES,
    AIProviderConfig,
    UniversalAIProvider,
    sanitize_context,
)
from azworxquant.v6.learning import run_structured_council
from azworxquant.v6.runtime import build_fixture_ledger
from azworxquant.v6.tick_import import REPO
from tests.test_v6_mission08 import _sample_record
from tools.recover_histdata import verify_histdata_zip


class _NoUsageExternalHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def do_POST(self):
        content = json.dumps({"summary": "External ok", "limits_mutable": False})
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps({
            "model": "oc/deepseek-v4.1-flash-free",
            "choices": [{"message": {"content": content}}],
        }).encode())


class TestMission13(unittest.TestCase):
    def test_rejects_unapproved_fixture_before_simulation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            bad_csv = Path(tmp) / "custom.csv"
            bad_csv.write_text("20260105 090000000,2000.00,2000.20,0\n", encoding="ascii")
            with self.assertRaisesRegex(ValueError, "unapproved synthetic fixture hash"):
                build_fixture_ledger(Path(tmp) / "ledger.sqlite", fixture_path=bad_csv)

    def test_sanitize_context_excludes_prior_regimes_and_distinguishes_reserved_vs_reported_tokens(self) -> None:
        approved_sha = next(iter(APPROVED_SYNTHETIC_FIXTURE_HASHES))
        _, rec = _sample_record(status="unvalidated", dataset=approved_sha)
        ctx = {
            "strategy": "S1",
            "dataset": approved_sha,
            "synthetic_authorized": True,
            "provenance_source": "approved-synthetic-fixture",
            "record": rec,
            "prior_episodes": [{"episode_id": "ep-1", "regime_tag": "drawdown-or-pnl-rejection"}],
        }
        san = sanitize_context(ctx)
        self.assertNotIn("prior_regimes", san)
        self.assertNotIn("drawdown-or-pnl-rejection", json.dumps(san))

        srv = ThreadingHTTPServer(("127.0.0.1", 0), _NoUsageExternalHandler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            cfg = AIProviderConfig(
                api_base_url=f"http://127.0.0.1:{srv.server_port}/v1",
                default_model="oc/deepseek-v4.1-flash-free",
                allowed_models=["oc/deepseek-v4.1-flash-free"],
                free_models=["oc/deepseek-v4.1-flash-free"],
                max_output_tokens=64,
                max_total_tokens=1000,
                max_retries=0,
                external_inference_enabled=True,
            )
            prov = UniversalAIProvider(cfg)
            op = prov.synthesize("MacroAnalyst", ctx)
            self.assertEqual(op["execution_mode"], "external-ai")
            self.assertEqual(op["returned_model"], "oc/deepseek-v4.1-flash-free")
            usage = prov.usage_report()
            self.assertGreater(usage["tokens_reserved"], 0)
            self.assertEqual(usage["tokens_reported"], 0)
        finally:
            srv.shutdown()
            srv.server_close()

    def test_council_cache_binds_endpoint_and_auth_settings(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            mem = Path(tmp) / "mem.sqlite"
            exp_id, rec = _sample_record(strategy="S1", status="unvalidated")

            p1 = UniversalAIProvider(AIProviderConfig(api_base_url="http://localhost:20128/v1", external_inference_enabled=False))
            r1 = run_structured_council(mem, exp_id, rec, provider=p1)
            p2 = UniversalAIProvider(AIProviderConfig(api_base_url="http://127.0.0.1:20128/v1", external_inference_enabled=True))
            r2 = run_structured_council(mem, exp_id, rec, provider=p2)
            self.assertNotEqual(r2["execution_mode"], "cached")
            self.assertNotEqual(r2["council_run_id"], r1["council_run_id"])

    def test_histdata_recovery_verifier(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            zpath = Path(tmp) / "hist.zip"
            with zipfile.ZipFile(zpath, "w") as zf:
                zf.writestr("XAUUSD.csv", b"20261102 090000000,2700.00,2700.20,0\n")

            with self.assertRaises(ValueError):
                verify_histdata_zip(zpath, REPO / "evidence")
            with self.assertRaisesRegex(ValueError, "ZIP SHA-256 mismatch"):
                verify_histdata_zip(zpath, Path(tmp) / "out")

            import hashlib
            raw_zip = zpath.read_bytes()
            zip_sha = hashlib.sha256(raw_zip).hexdigest()
            csv_sha = hashlib.sha256(b"20261102 090000000,2700.00,2700.20,0\n").hexdigest()
            with patch("tools.recover_histdata.EXPECTED_ZIP_SHA256", zip_sha), patch(
                "tools.recover_histdata.EXPECTED_CSV_SHA256", csv_sha
            ):
                res = verify_histdata_zip(zpath, Path(tmp) / "out")
                self.assertTrue(res["human_review_required"])
                self.assertTrue(Path(res["csv_extracted"]).exists())

    def test_captures_response_metadata_and_json_response_format(self) -> None:
        class _MetaHandler(BaseHTTPRequestHandler):
            seen_body: dict = {}

            def log_message(self, format, *args):
                return

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                _MetaHandler.seen_body = json.loads(self.rfile.read(length).decode("utf-8"))
                self.send_response(200)
                self.end_headers()
                self.wfile.write(json.dumps({
                    "model": "oc/deepseek-v4.1-flash-free",
                    "choices": [{"finish_reason": "length", "message": {"content": '{"summary": "cut'}}],
                    "usage": {
                        "prompt_tokens": 120,
                        "completion_tokens": 256,
                        "total_tokens": 376,
                        "completion_tokens_details": {"reasoning_tokens": 240},
                    },
                }).encode())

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
        srv = ThreadingHTTPServer(("127.0.0.1", 0), _MetaHandler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            cfg = AIProviderConfig(
                api_base_url=f"http://127.0.0.1:{srv.server_port}/v1",
                default_model="oc/deepseek-v4.1-flash-free",
                allowed_models=["oc/deepseek-v4.1-flash-free"],
                free_models=["oc/deepseek-v4.1-flash-free"],
                max_output_tokens=2048,
                max_total_tokens=4096,
                max_retries=0,
                external_inference_enabled=True,
                use_json_response_format=True,
            )
            prov = UniversalAIProvider(cfg)
            op = prov.synthesize("MacroAnalyst", ctx)
            self.assertEqual(op["execution_mode"], "deterministic-fallback")
            self.assertEqual(_MetaHandler.seen_body.get("response_format"), {"type": "json_object"})
            meta = prov.usage_report()["last_response_metadata"]
            self.assertEqual(meta["finish_reason"], "length")
            self.assertEqual(meta["prompt_tokens"], 120)
            self.assertEqual(meta["completion_tokens"], 256)
            self.assertEqual(meta["reasoning_tokens"], 240)
        finally:
            srv.shutdown()
            srv.server_close()


if __name__ == "__main__":
    unittest.main()
