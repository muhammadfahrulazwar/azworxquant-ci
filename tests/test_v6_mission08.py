"""Tests for V6.1 Mission 08 & 08B — Intelligence, Memory & Continuous Learning Hardening."""

from contextlib import closing
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest

from azworxquant.market_data.core import checksum
from azworxquant.v6.knowledge_graph import (
    benchmark_retrieval,
    build_knowledge_graph,
    retrieve_evidence,
)
from azworxquant.v6.learning import (
    export_learning_summary,
    export_obsidian_vault,
    ingest_experiment,
    measure_learning_performance,
    museum_of_failures,
    propose_next_hypothesis,
    run_learning_cycles,
    sync_from_registry,
    verified_episodes,
)
from azworxquant.v6.ledger import encode
from azworxquant.v6.tick_import import REPO


def _sample_record(
    *,
    strategy: str = "S2",
    status: str = "unvalidated",
    dataset: str = "a" * 64,
    model_mae: float | None = 0.1998,
    baseline_mae: float | None = 0.2429,
    net_pnl: str = "1.25",
    drawdown: str = "0.50",
    rollback_ref: str = "run-s0",
) -> tuple[str, dict]:
    record = {
        "workflow": "deterministic",
        "evaluator": "holdout-net-pnl-and-drawdown-v2",
        "observe": {
            "run": "run-dev-1",
            "structures": 25,
            "prediction": {
                "forecasts": 22,
                "resolved": 21,
                "model_mae": model_mae,
                "baseline_mae": baseline_mae,
            },
        },
        "record": {
            "champion": rollback_ref,
            "challenger": f"run-{strategy.lower()}",
            "dataset": dataset,
        },
        "evaluate": {
            "champion": {"net_pnl_usd": "0.00", "drawdown_usd": "0.00"},
            "challenger": {"net_pnl_usd": net_pnl, "drawdown_usd": drawdown},
        },
        "reflect": {
            "lesson": "Require authorized unseen data and matched baselines.",
            "contradiction": "Lower forecast error does not authorize strategy promotion.",
        },
        "propose": {"strategy_candidate": strategy, "status": status},
        "validate": {
            "reason": "synthetic evidence" if status == "unvalidated" else "evaluated",
            "approval": "human-only",
            "active_strategy_changed": False,
            "rollback_reference": rollback_ref,
        },
        "risk": {"rejections": 0, "limits_mutable": False},
    }
    return checksum(encode(record).encode()), record


class TestMission08Learning(unittest.TestCase):
    def test_memory_store_rejects_repo_path(self) -> None:
        inside = REPO / "evidence" / "learning_memory.sqlite"
        exp_id, rec = _sample_record()
        with self.assertRaises(ValueError):
            ingest_experiment(inside, exp_id, rec)

    def test_rejects_mismatched_experiment_id_and_conflicting_duplicate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            mem = Path(tmp) / "memory.sqlite"
            exp_id, rec = _sample_record()
            with self.assertRaises(ValueError):
                ingest_experiment(mem, "forged-id", rec)

            first = ingest_experiment(mem, exp_id, rec, created_utc="2026-12-07T12:00:00Z")
            second = ingest_experiment(mem, exp_id, rec, created_utc="2026-12-07T12:05:00Z")
            self.assertTrue(first["inserted"])
            self.assertFalse(second["inserted"])
            self.assertEqual(first["episode_id"], second["episode_id"])

            # Conflicting duplicate: tamper stored payload for same experiment_id
            with closing(sqlite3.connect(mem)) as db, db:
                db.execute("UPDATE episodes SET payload = '{}' WHERE experiment_id = ?", (exp_id,))
            with self.assertRaises(ValueError):
                ingest_experiment(mem, exp_id, rec)

    def test_tamper_detection_and_restart_persistence(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            mem = Path(tmp) / "memory.sqlite"
            exp_id, rec = _sample_record(status="rejected")
            ingest_experiment(mem, exp_id, rec)
            self.assertEqual(len(verified_episodes(mem)), 1)

            with closing(sqlite3.connect(mem)) as db, db:
                db.execute("UPDATE episodes SET net_pnl_usd = '9999.00' WHERE experiment_id = ?", (exp_id,))

            for fn in (verified_episodes, build_knowledge_graph, museum_of_failures, export_learning_summary):
                with self.assertRaises(ValueError):
                    fn(mem)

    def test_sync_from_registry_uses_verified_experiments_boundary(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            reg = Path(tmp) / "registry.sqlite"
            mem = Path(tmp) / "memory.sqlite"
            exp_id, rec = _sample_record()
            with closing(sqlite3.connect(reg)) as db, db:
                db.execute("CREATE TABLE experiments(id TEXT PRIMARY KEY, evidence TEXT NOT NULL)")
                db.execute(
                    "CREATE TABLE candidates(id TEXT PRIMARY KEY, strategy TEXT NOT NULL, "
                    "status TEXT NOT NULL, rollback_reference TEXT NOT NULL)"
                )
                db.execute("INSERT INTO experiments VALUES (?, ?)", (exp_id, encode(rec)))
                db.execute("INSERT INTO candidates VALUES (?, ?, ?, ?)", (exp_id, "S2", "unvalidated", "run-s0"))

            synced = sync_from_registry(mem, reg)
            self.assertEqual(len(synced), 1)
            self.assertTrue(synced[0]["inserted"])

            # Tamper candidate status in registry -> sync must fail closed
            with closing(sqlite3.connect(reg)) as db, db:
                db.execute("UPDATE candidates SET status = 'review-only' WHERE id = ?", (exp_id,))
            with self.assertRaises(ValueError):
                sync_from_registry(mem, reg)

    def test_separates_rejected_vs_unvalidated_and_multi_cycle_council(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            mem = Path(tmp) / "memory.sqlite"
            exp1, rec1 = _sample_record(strategy="S2", status="unvalidated", dataset="1" * 64)
            exp2, rec2 = _sample_record(strategy="S2", status="rejected", dataset="2" * 64, net_pnl="-3.50")

            cycles = run_learning_cycles(mem, [(exp1, rec1), (exp2, rec2)])
            self.assertEqual(len(cycles), 2)
            self.assertEqual(cycles[0]["roles_executed"], 7)
            # Second cycle retrieves first cycle's episode_id
            self.assertIn(cycles[0]["episode"]["episode_id"], cycles[1]["prior_episode_ids"])
            # Role-specific summaries are distinct
            summaries = {op["role"]: op["summary"] for op in cycles[1]["opinions"]}
            self.assertIn("Forecasts=22", summaries["PredictionAnalyst"])
            self.assertIn("proposed from dev observation", summaries["ChallengerProposer"])
            self.assertIn("prior_unvalidated=1", summaries["ChallengerProposer"])

            unval_prop = propose_next_hypothesis(mem, "S2", "1" * 64)
            self.assertEqual(unval_prop["decision"], "requires-real-data-validation")
            self.assertFalse(unval_prop["active_strategy_changed"])

            rej_prop = propose_next_hypothesis(mem, "S2", "2" * 64)
            self.assertEqual(rej_prop["decision"], "blocked-repeat")
            self.assertEqual(rej_prop["approval"], "human-only")
            self.assertFalse(rej_prop["limits_mutable"])

    def test_knowledge_graph_benchmark_and_obsidian_vault(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            mem = Path(tmp) / "memory.sqlite"
            vault = Path(tmp) / "vault"
            exp1, rec1 = _sample_record(strategy="S2", status="unvalidated", dataset="3" * 64)
            exp2, rec2 = _sample_record(strategy="S1", status="rejected", dataset="4" * 64)
            run_learning_cycles(mem, [(exp1, rec1), (exp2, rec2)])

            graph = build_knowledge_graph(mem)
            hits = retrieve_evidence(graph, strategy="S2", regime_tag="forecast-vs-pnl-divergence")
            self.assertEqual(len(hits), 1)
            self.assertEqual(len(hits[0]["episode_id"]), 64)

            bench = benchmark_retrieval(mem, strategy="S2", iterations=20)
            self.assertEqual(bench["matched_episodes"], bench["sqlite_matched"])
            self.assertGreaterEqual(bench["kg_total_ms"], 0.0)

            exported = export_obsidian_vault(mem, vault)
            self.assertEqual(exported["episodes_exported"], 2)
            self.assertEqual(exported["decisions_exported"], 2)
            self.assertTrue((vault / "00_Index.md").exists())
            self.assertTrue((vault / "museum_of_failures.md").exists())

    def test_optional_intelligence_dependencies(self) -> None:
        require = os.environ.get("AQ_REQUIRE_INTELLIGENCE") == "1"
        if not require:
            try:
                import networkx  # noqa: F401
                import psutil  # noqa: F401
            except ImportError:
                self.skipTest("optional intelligence dependencies not installed (set AQ_REQUIRE_INTELLIGENCE=1 to enforce)")

        with tempfile.TemporaryDirectory() as tmp:
            mem = Path(tmp) / "memory.sqlite"
            exp1, rec1 = _sample_record(strategy="S2", status="unvalidated", dataset="5" * 64)
            perf = measure_learning_performance(mem, [(exp1, rec1)], require_psutil=True)
            self.assertIsNotNone(perf["rss_after_mb"])
            nx_graph = build_knowledge_graph(mem).to_networkx()
            self.assertGreater(nx_graph.number_of_nodes(), 0)

    def test_dashboard_render_includes_intelligence_ui(self) -> None:
        from unittest.mock import patch
        import azworxquant.v6.dashboard as dash

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "ledger.sqlite"
            mem = Path(tmp) / "memory.sqlite"
            exp1, rec1 = _sample_record(strategy="S2", status="unvalidated", dataset="6" * 64)
            run_learning_cycles(mem, [(exp1, rec1)])

            manifest = {"strategy": "S2", "scenario": "baseline", "partition": "holdout"}
            evidence = {
                "replay": {
                    "strategy": "S2",
                    "synthetic": True,
                    "cash_usd": "1000.00",
                    "net_pnl_usd": "1.25",
                    "max_drawdown_usd": "0.50",
                    "fills": [],
                    "orders": [],
                },
                "bars": [{"start": "2026-12-07T00:00:00+00:00", "open": "2650", "high": "2651", "low": "2649", "close": "2650.5"}],
                "structure": [],
                "equity": [{"utc": "2026-12-07T00:00:00+00:00", "equity": 1000.0, "drawdown": 0.0}],
            }
            with closing(sqlite3.connect(db_path)) as db, db:
                db.execute("CREATE TABLE simulation_run (id TEXT PRIMARY KEY, manifest TEXT NOT NULL, evidence TEXT NOT NULL, status TEXT NOT NULL)")
                db.execute("CREATE TABLE simulation_integrity (run_id TEXT PRIMARY KEY, digest TEXT NOT NULL)")
                man_json = encode(manifest)
                ev_json = encode(evidence)
                run_id = checksum(man_json.encode())
                digest = checksum(encode([man_json, ev_json]).encode())
                db.execute("INSERT INTO simulation_run VALUES (?, ?, ?, ?)", (run_id, man_json, ev_json, "completed"))
                db.execute("INSERT INTO simulation_integrity VALUES (?, ?)", (run_id, digest))

            bundle = b"window.LightweightCharts={createChart:()=>({addSeries:()=>({setData:()=>{}}),timeScale:()=>({fitContent:()=>{}})}),createSeriesMarkers:()=>({setMarkers:()=>{}}),CandlestickSeries:'c',LineSeries:'l'};"
            lic = b"Apache-2.0"
            with patch.object(dash, "BUNDLE_SHA256", checksum(bundle)), patch.object(dash, "LICENSE_SHA256", checksum(lic)):
                html_bytes = dash.render(db_path, run_id, bundle, lic, memory=mem)

            html_text = html_bytes.decode("utf-8")
            self.assertIn('id="intelligence"', html_text)
            self.assertIn("#learning-episodes", html_text)
            self.assertIn(exp1, html_text)

            require_browser = os.environ.get("AQ_REQUIRE_BROWSER") == "1"
            try:
                from playwright.sync_api import sync_playwright
            except ImportError:
                if require_browser:
                    raise
                return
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
                    return
                page = browser.new_page()
                page.set_content(html_text)
                self.assertEqual(page.get_attribute("html", "data-ready"), "true")
                self.assertTrue(page.locator("#intelligence").is_visible())
                self.assertEqual(page.locator("#learning-episodes tr").count(), 1)
                self.assertGreater(page.locator("#learning-kg tr").count(), 0)
                self.assertEqual(page.locator("#learning-council tr").count(), 1)
                browser.close()


if __name__ == "__main__":
    unittest.main()
