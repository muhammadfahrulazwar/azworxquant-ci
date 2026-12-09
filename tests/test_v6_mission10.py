"""Tests for V6.1 Mission 10 & 10B — Secure AI Policy, CLI Integration, Engine & Market Contracts."""

from contextlib import closing
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from urllib.parse import urlunsplit

from azworxquant.market_data.core import checksum
import azworxquant.v6.dashboard as dash
from azworxquant.v6.ai_provider import (
    APPROVED_SYNTHETIC_FIXTURE_HASHES,
    AIProviderConfig,
    UniversalAIProvider,
    load_ai_config,
    sanitize_context,
)
from azworxquant.v6.markets import (
    CCXTReadOnlyAdapter,
    FOREX_METALS_SPECS,
    SolanaMarketAdapter,
)
from azworxquant.v6.runtime import build_fixture_ledger
from tests.test_v6_mission08 import _sample_record


class _MockGatewayHandler(BaseHTTPRequestHandler):
    mode = "ok"

    def log_message(self, format, *args):
        return

    def do_GET(self):
        if self.path == "/v1/models":
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"data": [{"id": "mock-free"}, {"id": "mock-paid"}]}).encode())
            return
        self.send_response(404)
        self.end_headers()

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length).decode("utf-8"))
        if self.mode == "auth_error":
            self.send_response(401)
            self.end_headers()
            self.wfile.write(b"invalid key sk-secret-token-9999")
            return
        if self.mode == "rate_limit":
            self.send_response(429)
            self.end_headers()
            return
        if self.mode == "timeout":
            time.sleep(0.35)
            try:
                self.send_response(200)
                self.end_headers()
            except OSError:
                pass
            return
        if self.mode == "oversized":
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"x" * 2048)
            return
        if self.mode == "invalid_json":
            self.send_response(200)
            self.end_headers()
            self.wfile.write(json.dumps({"choices": [{"message": {"content": "not-json"}}]}).encode())
            return
        if self.mode == "mutable_risk":
            content = json.dumps({"summary": "override", "limits_mutable": True})
            self.send_response(200)
            self.end_headers()
            self.wfile.write(json.dumps({"choices": [{"message": {"content": content}}]}).encode())
            return

        content = json.dumps({
            "summary": f"Analyzed via {body['model']}",
            "limits_mutable": False,
        })
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps({
            "choices": [{"message": {"content": content}}],
            "usage": {"total_tokens": 120},
        }).encode())


class TestMission10(unittest.TestCase):
    def test_example_config_and_adversarial_url_security(self) -> None:
        cfg = load_ai_config(Path("configs/ai_provider.example.json"))
        self.assertEqual(cfg.provider_name, "9router")
        self.assertFalse(cfg.external_inference_enabled)
        self.assertFalse(cfg.paid_usage_permitted)
        self.assertFalse(cfg.non_loopback_approved)

        # Reject non-loopback without approval, HTTP remote, and embedded credentials
        for bad_kwargs in (
            {"api_base_url": "https://api.openrouter.ai/api/v1", "non_loopback_approved": False},
            {"api_base_url": "http://api.openrouter.ai/api/v1", "non_loopback_approved": True},
            {"api_base_url": urlunsplit(("http", "@".join(("fixture-user", "localhost:20128")), "/v1", "", ""))},
        ):
            with self.assertRaises(ValueError):
                AIProviderConfig(**bad_kwargs)

        # Reject private/non-synthetic evidence in sanitize_context
        _, rec = _sample_record(status="rejected")
        with self.assertRaises(ValueError):
            sanitize_context({"strategy": "S2", "dataset": "a" * 64, "record": rec, "synthetic_authorized": False})

    def test_paid_policy_allowlist_token_budget_and_oversized_response(self) -> None:
        server = ThreadingHTTPServer(("127.0.0.1", 0), _MockGatewayHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            base = f"http://127.0.0.1:{server.server_port}/v1"
            approved_sha = next(iter(APPROVED_SYNTHETIC_FIXTURE_HASHES))
            _, rec = _sample_record(dataset=approved_sha)
            ctx = {
                "strategy": "S2",
                "dataset": approved_sha,
                "synthetic_authorized": True,
                "provenance_source": "approved-synthetic-fixture",
                "record": rec,
                "prior_episodes": [],
            }

            with patch.dict(os.environ, {"AZWORX_AI_API_KEY": "sk-secret-token-9999"}):
                # Paid/unknown model blocked when paid_usage_permitted=False
                cfg_paid_block = AIProviderConfig(
                    api_base_url=base,
                    default_model="mock-paid",
                    allowed_models=["mock-free", "mock-paid"],
                    free_models=["mock-free"],
                    external_inference_enabled=True,
                    paid_usage_permitted=False,
                )
                prov_block = UniversalAIProvider(cfg_paid_block)
                self.assertEqual(prov_block.synthesize("MacroAnalyst", ctx)["fallback_reason"], "paid_or_unknown_model_blocked")

                # Unallowlisted model blocked
                cfg_unlisted = AIProviderConfig(
                    api_base_url=base,
                    default_model="unknown-model",
                    allowed_models=["mock-free"],
                    free_models=["mock-free"],
                    external_inference_enabled=True,
                )
                self.assertEqual(UniversalAIProvider(cfg_unlisted).synthesize("MacroAnalyst", ctx)["fallback_reason"], "model_not_allowlisted")

                # Free model succeeds, respects token budget and max_response_bytes
                cfg_free = AIProviderConfig(
                    api_base_url=base,
                    default_model="mock-free",
                    allowed_models=["mock-free"],
                    free_models=["mock-free"],
                    max_output_tokens=100,
                    max_total_tokens=600,
                    max_response_bytes=512,
                    timeout_seconds=0.15,
                    max_retries=0,
                    external_inference_enabled=True,
                )
                prov = UniversalAIProvider(cfg_free)
                _MockGatewayHandler.mode = "ok"
                op = prov.synthesize("MacroAnalyst", ctx)
                self.assertIn("mock-free", op["provider"])
                # Second call exceeds max_total_tokens (120 + 100 > 150)
                self.assertEqual(prov.synthesize("MacroAnalyst", ctx)["fallback_reason"], "token_budget_exhausted")

                # Oversized response blocked
                prov_size = UniversalAIProvider(cfg_free)
                _MockGatewayHandler.mode = "oversized"
                self.assertIn("response_too_large", prov_size.synthesize("MacroAnalyst", ctx)["fallback_reason"])

                # Auth error redacts key
                prov_auth = UniversalAIProvider(cfg_free)
                _MockGatewayHandler.mode = "auth_error"
                op_auth = prov_auth.synthesize("MacroAnalyst", ctx)
                self.assertTrue(op_auth["fallback_reason"].startswith("auth_error"))
                self.assertNotIn("sk-secret-token-9999", json.dumps(prov_auth.usage_report()))
        finally:
            server.shutdown()
            server.server_close()

    def test_end_to_end_runtime_cli_with_mock_provider(self) -> None:
        server = ThreadingHTTPServer(("127.0.0.1", 0), _MockGatewayHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            _MockGatewayHandler.mode = "ok"
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                cfg_path = root / "provider.json"
                out_dir = root / "out"
                cfg_path.write_text(json.dumps({
                    "provider_name": "9router",
                    "api_base_url": f"http://127.0.0.1:{server.server_port}/v1",
                    "default_model": "mock-free",
                    "allowed_models": ["mock-free"],
                    "free_models": ["mock-free"],
                    "external_inference_enabled": True,
                    "paid_usage_permitted": False,
                }), encoding="utf-8")

                disc = subprocess.run(
                    [sys.executable, "-m", "azworxquant.v6.runtime", "--provider-config", str(cfg_path), "--discover-models"],
                    capture_output=True, text=True, check=True,
                )
                self.assertEqual(json.loads(disc.stdout)["models"], ["mock-free", "mock-paid"])

                run_cli = subprocess.run(
                    [sys.executable, "-m", "azworxquant.v6.runtime", "--provider-config", str(cfg_path), "--output-dir", str(out_dir)],
                    capture_output=True, text=True, check=True,
                )
                payload = json.loads(run_cli.stdout)
                self.assertEqual(payload["provider_usage"]["provider"], "9router")
                self.assertGreater(payload["provider_usage"]["requests_used"], 0)
                self.assertTrue((out_dir / "ledger.sqlite").exists())
                self.assertTrue((out_dir / "memory.sqlite").exists())
                self.assertTrue((out_dir / "research_summary.md").exists())
        finally:
            server.shutdown()
            server.server_close()

    def test_non_overlapping_dev_holdout_candle_availability_and_code_hash(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ledger = Path(tmp) / "ledger.sqlite"
            seeded = build_fixture_ledger(ledger)
            self.assertNotEqual(seeded["code_sha256"], seeded["dataset_sha256"])
            runs = seeded["runs"]

            with closing(sqlite3.connect(ledger)) as db:
                dev_row = json.loads(
                    db.execute("SELECT evidence FROM simulation_run WHERE id = ?", (runs["S1:window-a:dev"],)).fetchone()[0]
                )
                hold_row = json.loads(
                    db.execute("SELECT evidence FROM simulation_run WHERE id = ?", (runs["S1:window-a:holdout"],)).fetchone()[0]
                )
            dev_times = {row["utc"] for row in dev_row["equity"]}
            hold_times = {row["utc"] for row in hold_row["equity"]}
            self.assertTrue(dev_times.isdisjoint(hold_times))
            if dev_row["equity"] and dev_row["bars"]:
                max_dev_utc = max(row["utc"] for row in dev_row["equity"])
                self.assertLessEqual(max(b["available_at"] for b in dev_row["bars"]), max_dev_utc)

    def test_strengthened_ccxt_and_solana_market_contracts(self) -> None:
        self.assertEqual(set(FOREX_METALS_SPECS), {"XAU/USD", "EUR/USD", "GBP/USD"})

        ccxt = CCXTReadOnlyAdapter()
        self.assertFalse(ccxt.can_submit_orders)
        self.assertFalse(ccxt.is_connected_live)
        btc = ccxt.map_market_metadata({
            "symbol": "BTC/USDT",
            "exchange": "binance",
            "precisionMode": "TICK_SIZE",
            "precision": {"price": "0.01", "amount": "0.0001"},
            "limits": {"amount": {"min": "0.001"}},
        })
        self.assertEqual(btc.price_tick, Decimal("0.01"))
        self.assertEqual(btc.quantity_step, Decimal("0.0001"))
        self.assertEqual(btc.min_quantity, Decimal("0.001"))

        sol = SolanaMarketAdapter()
        self.assertFalse(sol.can_create_wallet)
        self.assertFalse(sol.can_submit_transactions)
        mint = "So11111111111111111111111111111111111111112"
        inst, tok = sol.normalize_token({
            "mint": mint,
            "symbol": "MEME",
            "decimals": 6,
            "pool_address": "Pool111111111111111111111111111111111111111",
            "provider_provenance": "synthetic-dexscreener-fixture",
            "price_usd": "0.001234",
            "mint_authority_revoked": True,
            "freeze_authority_revoked": True,
            "top10_holder_pct": "18.5",
            "liquidity_usd": "45000",
        })
        self.assertEqual(inst.instrument_id, f"{mint}.SOL_RO")
        self.assertTrue(tok.risk.passes_basic_checks)

        # Reject invalid mint, wrong bool type, and out-of-range numeric
        with self.assertRaises(ValueError):
            sol.normalize_token({"mint": "short", "symbol": "X", "decimals": 6, "pool_address": "p", "provider_provenance": "x", "price_usd": "1", "mint_authority_revoked": True, "freeze_authority_revoked": True, "top10_holder_pct": "10", "liquidity_usd": "20000"})
        with self.assertRaises(ValueError):
            sol.normalize_token({"mint": mint, "symbol": "X", "decimals": 6, "pool_address": "p", "provider_provenance": "x", "price_usd": "1", "mint_authority_revoked": "true", "freeze_authority_revoked": True, "top10_holder_pct": "10", "liquidity_usd": "20000"})

        # Dashboard operator panel never leaks API key
        with tempfile.TemporaryDirectory() as tmp:
            ledger = Path(tmp) / "ledger.sqlite"
            seeded = build_fixture_ledger(ledger)
            bundle = b"window.LightweightCharts={createChart:()=>({addSeries:()=>({setData:()=>{}}),timeScale:()=>({fitContent:()=>{}})}),createSeriesMarkers:()=>({setMarkers:()=>{}}),CandlestickSeries:'c',LineSeries:'l'};"
            lic = b"Apache-2.0"
            with patch.dict(os.environ, {"AZWORX_AI_API_KEY": "sk-never-in-html"}):
                cfg = load_ai_config(Path("configs/ai_provider.example.json"))
                with patch.multiple(dash, BUNDLE_SHA256=checksum(bundle), LICENSE_SHA256=checksum(lic)):
                    html = dash.render(
                        ledger,
                        seeded["runs"]["S0:window-a:holdout"],
                        bundle,
                        lic,
                        provider_status=cfg.public_summary(),
                    ).decode("utf-8")
            self.assertIn('id="operator"', html)
            self.assertNotIn("sk-never-in-html", html)


if __name__ == "__main__":
    unittest.main()
