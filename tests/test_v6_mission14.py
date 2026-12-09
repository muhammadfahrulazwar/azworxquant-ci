"""Tests for V6.1 Mission 14 — Integrated 7-Role Async AI Council & Dashboard Per-Role View."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib
import json
import os
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

from azworxquant.market_data.core import StorageError, checksum, publish
import azworxquant.v6.dashboard as dash
from azworxquant.v6.ai_provider import (
    APPROVED_SYNTHETIC_FIXTURE_HASHES,
    AIProviderConfig,
    UniversalAIProvider,
)
from azworxquant.v6.knowledge_graph import build_knowledge_graph, retrieve_evidence
from azworxquant.v6.learning import export_obsidian_vault, run_async_research_council
from azworxquant.v6.runtime import build_fixture_ledger, run_research_pipeline
from tests.test_v6_mission08 import _sample_record
import tools.run_mission14_council as m14_runner


class _SevenRoleMockHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length).decode("utf-8"))
        sys_msg = body["messages"][0]["content"]
        role = sys_msg.split("You are ", 1)[1].split(" in ", 1)[0]
        content = json.dumps({
            "summary": f"{role} concise analysis on approved synthetic fixture.",
            "limits_mutable": False,
        })
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps({
            "model": "deepseek-v4.1-flash-free",
            "choices": [{"finish_reason": "stop", "message": {"content": content}}],
            "usage": {"prompt_tokens": 200, "completion_tokens": 40, "total_tokens": 240},
        }).encode())


class TestMission14(unittest.TestCase):
    def test_async_seven_role_council_telemetry_and_memory_integration(self) -> None:
        approved_sha = next(iter(APPROVED_SYNTHETIC_FIXTURE_HASHES))
        exp1, rec1 = _sample_record(strategy="S1", status="unvalidated", dataset=approved_sha)
        exp2, rec2 = _sample_record(strategy="S1", status="unvalidated", dataset=approved_sha, net_pnl="2.50")

        srv = ThreadingHTTPServer(("127.0.0.1", 0), _SevenRoleMockHandler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                mem = root / "memory.sqlite"
                vault = root / "vault"
                cfg = AIProviderConfig(
                    provider_name="9router",
                    api_base_url=f"http://127.0.0.1:{srv.server_port}/v1",
                    default_model="oc/deepseek-v4.1-flash-free",
                    allowed_models=["oc/deepseek-v4.1-flash-free"],
                    free_models=["oc/deepseek-v4.1-flash-free"],
                    max_output_tokens=2048,
                    max_total_tokens=32768,
                    request_budget=7,
                    max_retries=0,
                    external_inference_enabled=True,
                    paid_usage_permitted=False,
                    use_json_response_format=True,
                )
                prov = UniversalAIProvider(cfg)
                res1 = run_async_research_council(
                    mem,
                    exp1,
                    rec1,
                    provider=prov,
                    synthetic_authorized=True,
                    provenance_source="approved-synthetic-fixture",
                    max_workers=2,
                )
                self.assertEqual(res1["roles_executed"], 7)
                self.assertEqual(res1["execution_mode"], "external-ai")
                self.assertEqual(prov.usage_report()["requests_used"], 7)
                self.assertEqual(len(res1["telemetry"]["per_role_latency_ms"]), 7)
                self.assertGreaterEqual(res1["telemetry"]["total_duration_ms"], 0.0)
                self.assertGreater(res1["telemetry"]["tracemalloc_peak_kb"], 0.0)

                # Cycle 2 retrieves Cycle 1 deterministically without extra API budget
                res2 = run_async_research_council(mem, exp2, rec2, max_workers=2)
                self.assertEqual(res2["execution_mode"], "deterministic-fallback")
                self.assertIn(res1["episode"]["episode_id"], res2["prior_episode_ids"])

                graph = build_knowledge_graph(mem)
                self.assertEqual(len(retrieve_evidence(graph, strategy="S1")), 2)
                exported = export_obsidian_vault(mem, vault)
                self.assertEqual(exported["episodes_exported"], 2)
                self.assertEqual(exported["decisions_exported"], 2)
        finally:
            srv.shutdown()
            srv.server_close()

    def test_dashboard_renders_per_role_ai_opinions_and_launcher_script_exists(self) -> None:
        self.assertTrue(Path("tools/run_mission14_council.py").exists())
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ledger = root / "ledger.sqlite"
            mem = root / "memory.sqlite"
            seeded = build_fixture_ledger(ledger)
            exp1, rec1 = _sample_record(strategy="S1", status="unvalidated", dataset=seeded["dataset_sha256"])
            run_async_research_council(mem, exp1, rec1)

            bundle = b"window.LightweightCharts={createChart:()=>({addSeries:()=>({setData:()=>{}}),timeScale:()=>({fitContent:()=>{}})}),createSeriesMarkers:()=>({setMarkers:()=>{}}),CandlestickSeries:'c',LineSeries:'l'};"
            lic = b"Apache-2.0"
            with patch.multiple(dash, BUNDLE_SHA256=checksum(bundle), LICENSE_SHA256=checksum(lic)):
                html_text = dash.render(
                    ledger,
                    seeded["runs"]["S0:window-a:holdout"],
                    bundle,
                    lic,
                    memory=mem,
                ).decode("utf-8")

            self.assertIn("learning-council-roles", html_text)
            require_browser = os.environ.get("AQ_REQUIRE_BROWSER") == "1"
            try:
                sync_playwright = importlib.import_module("playwright.sync_api").sync_playwright
            except ImportError:
                if require_browser:
                    raise
                self.skipTest("playwright not installed")

            with sync_playwright() as p:
                browser = None
                channel = os.environ.get("AQ_PLAYWRIGHT_CHANNEL")
                if require_browser:
                    options = ({"channel": channel} if channel else {},)
                else:
                    options = ({"channel": "msedge"}, {"channel": "chrome"}, {})
                for kwargs in options:
                    try:
                        browser = p.chromium.launch(**kwargs)
                        break
                    except Exception:
                        if require_browser:
                            raise
                        continue
                if browser is None:
                    if require_browser:
                        raise RuntimeError("No Playwright browser executable available")
                    self.skipTest("No Playwright browser executable available")
                page = browser.new_page()
                page.set_content(html_text)
                self.assertEqual(page.locator("#learning-council-roles tr").count(), 7)
                browser.close()

    def test_concurrent_budget_reservations_cache_and_partial_execution_counts(self) -> None:
        approved_sha = next(iter(APPROVED_SYNTHETIC_FIXTURE_HASHES))
        exp1, rec1 = _sample_record(strategy="S1", status="unvalidated", dataset=approved_sha)

        class _SlowSevenRoleHandler(_SevenRoleMockHandler):
            def do_POST(self):
                import time

                time.sleep(0.05)
                super().do_POST()

        srv = ThreadingHTTPServer(("127.0.0.1", 0), _SlowSevenRoleHandler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                mem = root / "memory.sqlite"
                # Request budget = 3 with max_workers = 7 simultaneous threads
                cfg = AIProviderConfig(
                    provider_name="9router",
                    api_base_url=f"http://127.0.0.1:{srv.server_port}/v1",
                    default_model="oc/deepseek-v4.1-flash-free",
                    allowed_models=["oc/deepseek-v4.1-flash-free"],
                    free_models=["oc/deepseek-v4.1-flash-free"],
                    max_output_tokens=2048,
                    max_total_tokens=32768,
                    request_budget=3,
                    max_retries=0,
                    external_inference_enabled=True,
                    paid_usage_permitted=False,
                    use_json_response_format=True,
                )
                prov = UniversalAIProvider(cfg)
                res = run_async_research_council(
                    mem,
                    exp1,
                    rec1,
                    provider=prov,
                    synthetic_authorized=True,
                    provenance_source="approved-synthetic-fixture",
                    max_workers=7,
                )
                usage = prov.usage_report()
                self.assertEqual(usage["requests_used"], 3)
                self.assertEqual(len(usage["role_response_metadata"]), 3)
                self.assertEqual(res["execution_mode"], "partial-external-ai")
                self.assertEqual(
                    res["execution_mode_counts"],
                    {"external-ai": 3, "deterministic-fallback": 4, "cached": 0},
                )

                # Second call with same experiment + provider binding must hit cache without extra API calls
                res_cached = run_async_research_council(
                    mem,
                    exp1,
                    rec1,
                    provider=prov,
                    synthetic_authorized=True,
                    provenance_source="approved-synthetic-fixture",
                    max_workers=7,
                )
                self.assertEqual(res_cached["execution_mode"], "cached")
                self.assertEqual(res_cached["execution_mode_counts"]["cached"], 7)
                self.assertEqual(prov.usage_report()["requests_used"], 3)

                # Tight token budget under concurrency cannot be exceeded
                cfg_tok = AIProviderConfig(
                    provider_name="9router",
                    api_base_url=f"http://127.0.0.1:{srv.server_port}/v1",
                    default_model="oc/deepseek-v4.1-flash-free",
                    allowed_models=["oc/deepseek-v4.1-flash-free"],
                    free_models=["oc/deepseek-v4.1-flash-free"],
                    max_output_tokens=2048,
                    max_total_tokens=5000,
                    request_budget=7,
                    max_retries=0,
                    external_inference_enabled=True,
                    paid_usage_permitted=False,
                    use_json_response_format=True,
                )
                prov_tok = UniversalAIProvider(cfg_tok)
                exp2, rec2 = _sample_record(strategy="S1", status="unvalidated", dataset=approved_sha, net_pnl="3.25")
                run_async_research_council(
                    mem,
                    exp2,
                    rec2,
                    provider=prov_tok,
                    synthetic_authorized=True,
                    provenance_source="approved-synthetic-fixture",
                    max_workers=7,
                )
                self.assertLessEqual(prov_tok.usage_report()["tokens_used"], 5000)
                self.assertLessEqual(prov_tok.usage_report()["requests_used"], 2)
        finally:
            srv.shutdown()
            srv.server_close()

    def test_pipeline_async_council_sends_role_specific_dev_evidence_without_holdout(self) -> None:
        captured_prompts: dict[str, dict] = {}
        lock = threading.Lock()

        class _CapturingHandler(BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                return

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length).decode("utf-8"))
                sys_msg = body["messages"][0]["content"]
                role = sys_msg.split("You are ", 1)[1].split(" in ", 1)[0]
                user_json = json.loads(body["messages"][1]["content"])
                with lock:
                    captured_prompts[role] = user_json
                content = json.dumps({
                    "summary": f"{role} verified dev evidence.",
                    "limits_mutable": False,
                })
                self.send_response(200)
                self.end_headers()
                self.wfile.write(json.dumps({
                    "model": "deepseek-v4.1-flash-free",
                    "choices": [{"finish_reason": "stop", "message": {"content": content}}],
                    "usage": {"prompt_tokens": 180, "completion_tokens": 30, "total_tokens": 210},
                }).encode())

        srv = ThreadingHTTPServer(("127.0.0.1", 0), _CapturingHandler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                ledger = root / "ledger.sqlite"
                seeded = build_fixture_ledger(ledger)
                runs = seeded["runs"]
                cfg = AIProviderConfig(
                    provider_name="9router",
                    api_base_url=f"http://127.0.0.1:{srv.server_port}/v1",
                    default_model="oc/deepseek-v4.1-flash-free",
                    allowed_models=["oc/deepseek-v4.1-flash-free"],
                    free_models=["oc/deepseek-v4.1-flash-free"],
                    max_output_tokens=2048,
                    max_total_tokens=32768,
                    request_budget=7,
                    max_retries=0,
                    external_inference_enabled=True,
                    paid_usage_permitted=False,
                    use_json_response_format=True,
                )
                prov = UniversalAIProvider(cfg)
                summary = run_research_pipeline(
                    ledger_path=ledger,
                    registry_path=root / "registry.sqlite",
                    memory_path=root / "memory.sqlite",
                    vault_dir=root / "vault",
                    cycles=[{
                        "champion_id": runs["S0:window-a:holdout"],
                        "challenger_id": runs["S1:window-a:holdout"],
                        "observation_id": runs["S1:window-a:dev"],
                    }],
                    provider=prov,
                    async_council=True,
                    max_workers=1,
                )
                self.assertEqual(summary["cycles"][0]["execution_mode"], "external-ai")
                self.assertTrue(summary["provider_config"]["all_roles_external_ai"])
                self.assertIn("telemetry", summary["cycles"][0])
                self.assertEqual(len(captured_prompts), 7)
                # Verify role-specific dev evidence and absence of holdout outcomes
                self.assertIn("price_range", captured_prompts["MacroAnalyst"])
                self.assertIn("structure_summary", captured_prompts["StructureAnalyst"])
                self.assertIn("prediction", captured_prompts["PredictionAnalyst"])
                self.assertIn("dev_rejections", captured_prompts["RiskReviewer"])
                self.assertIn("dev_closed_trades", captured_prompts["ChallengerProposer"])
                self.assertIn("evaluator_status", captured_prompts["Evaluator"])
                self.assertIn("lesson", captured_prompts["ReflectionArchivist"])
                for payload in captured_prompts.values():
                    self.assertEqual(payload["dev_partition"], "development")
                    self.assertTrue(payload["holdout_excluded"])
                    self.assertNotIn("evaluate", payload)
                    self.assertNotIn("prior_episodes", payload)
        finally:
            srv.shutdown()
            srv.server_close()

    def test_operator_runner_end_to_end_mock_generates_dashboard(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bundle_path = root / "bundle.js"
            lic_path = root / "LICENSE"
            bundle = b"window.LightweightCharts={createChart:()=>({addSeries:()=>({setData:()=>{}}),timeScale:()=>({fitContent:()=>{}})}),createSeriesMarkers:()=>({setMarkers:()=>{}}),CandlestickSeries:'c',LineSeries:'l'};"
            lic = b"Apache-2.0"
            bundle_path.write_bytes(bundle)
            lic_path.write_bytes(lic)
            with patch.multiple(dash, BUNDLE_SHA256=checksum(bundle), LICENSE_SHA256=checksum(lic)), patch.multiple(
                m14_runner, BUNDLE_SHA256=checksum(bundle), LICENSE_SHA256=checksum(lic)
            ):
                rc = m14_runner.main([
                    "--output-dir", str(root / "out"),
                    "--bundle", str(bundle_path),
                    "--license", str(lic_path),
                    "--mock",
                    "--no-open",
                ])
            self.assertEqual(rc, 0)
            self.assertTrue((root / "out" / "dashboard.html").exists())
            self.assertTrue((root / "out" / "research_summary.md").exists())
            self.assertIn("learning-council-roles", (root / "out" / "dashboard.html").read_text(encoding="utf-8"))

            # Repeated execution on the same output directory must succeed (atomic replacement of derived reports)
            with patch.multiple(dash, BUNDLE_SHA256=checksum(bundle), LICENSE_SHA256=checksum(lic)), patch.multiple(
                m14_runner, BUNDLE_SHA256=checksum(bundle), LICENSE_SHA256=checksum(lic)
            ):
                rc2 = m14_runner.main([
                    "--output-dir", str(root / "out"),
                    "--bundle", str(bundle_path),
                    "--license", str(lic_path),
                    "--mock",
                    "--no-open",
                ])
            self.assertEqual(rc2, 0)

            # Immutable market-data publish semantics remain strict
            immut_path = root / "immutable.bin"
            publish(immut_path, b"immutable-v1")
            with self.assertRaises(StorageError):
                publish(immut_path, b"immutable-v2")


if __name__ == "__main__":
    unittest.main()
