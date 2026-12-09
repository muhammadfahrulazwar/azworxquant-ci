"""Unified executable AI research runtime for V6.1 Mission 09–10B.

Connects real synthetic fixture parsing, candle aggregation, causal market
structure, reference backtest/scalping execution, UniversalAIProvider, council
registry, episodic/semantic memory, knowledge graph, Obsidian vault, and
dashboard without altering frozen evaluators, risk limits, or execution gates.
"""

import argparse
from contextlib import closing
from decimal import Decimal
import importlib
import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import tempfile

from azworxquant.market_data.core import checksum, publish
from azworxquant.v6.ai_provider import (
    APPROVED_SYNTHETIC_FIXTURE_HASHES,
    AIProviderConfig,
    UniversalAIProvider,
)
from azworxquant.v6.ai_gateway import AIGateway, parse_registry, strict_json
from azworxquant.v6.candles import CandleAggregator
from azworxquant.v6.council import cycle as council_cycle, verified_experiments
from azworxquant.v6.dashboard import render as render_dashboard
from azworxquant.v6.knowledge_graph import benchmark_retrieval, build_knowledge_graph
from azworxquant.v6.learning import (
    OfflineRuleCouncilProvider,
    _validate_external_path,
    export_learning_summary,
    export_obsidian_vault,
    propose_next_hypothesis,
    run_async_research_council,
    run_structured_council,
    verified_council_runs,
    verified_lessons,
)
from azworxquant.v6.ledger import encode, read_completed
from azworxquant.v6.quotes import QuoteTick, parse_fixture
from azworxquant.v6.scalping import EmaCross, RiskPolicy, START_CASH
from azworxquant.v6.structure import MarketStructure

DEFAULT_FIXTURE = Path(__file__).resolve().parents[2] / "fixtures/synthetic_xauusd_mission01.csv"

CANDIDATE_LLM_ARTIFACT = {
    "model": "Qwen/Qwen2.5-0.5B-Instruct-GGUF",
    "revision": "9217f5db79a29953eb74d5343926648285ec7e67",
    "filename": "qwen2.5-0.5b-instruct-q4_k_m.gguf",
    "size_bytes": 491400032,
    "sha256": "74a4da8c9fdbcd15bd1f6d01d621410d31c6fc00986f5eb687824e7b93d7a9db",
    "license": "Apache-2.0",
    "expected_rss_mb": 1100,
    "approval_required": True,
}


def local_ai_readiness() -> dict:
    """Inspect actual runtime state, hardware, and engine/LLM availability."""
    ram_gb = None
    if importlib.util.find_spec("psutil") is not None:
        psutil = importlib.import_module("psutil")
        ram_gb = round(psutil.virtual_memory().total / (1024**3), 2)

    has_genai = importlib.util.find_spec("onnxruntime_genai") is not None
    has_nautilus = importlib.util.find_spec("nautilus_trader") is not None
    nautilus_ver = None
    if has_nautilus:
        from importlib.metadata import version

        nautilus_ver = version("nautilus_trader")

    return {
        "active_provider": OfflineRuleCouncilProvider.provider_id,
        "local_llm_status": "BLOCKED",
        "reason": (
            "Owner approval required to download reviewed GGUF artifact "
            f"({CANDIDATE_LLM_ARTIFACT['filename']}, {CANDIDATE_LLM_ARTIFACT['size_bytes']} bytes); "
            "onnxruntime-genai installed=" + str(has_genai)
        ),
        "candidate_artifact": CANDIDATE_LLM_ARTIFACT,
        "hardware": {
            "cpu_cores": os.cpu_count(),
            "ram_gb": ram_gb,
            "onnxruntime_genai_installed": has_genai,
        },
        "bounds": {
            "max_context_chars": 2048,
            "max_output_tokens": 256,
            "max_rss_mb": 4096,
            "timeout_seconds": 30.0,
        },
        "engine_readiness": {
            "nautilus_installed": has_nautilus,
            "nautilus_version": nautilus_ver,
            "native_rc10_gate": "CLOSED_UNTIL_2026_12_10_10_08_15_WIB",
        },
    }


def _run_reference_slice(
    slice_ticks: tuple[QuoteTick, ...],
    structures: list,
    strategy: str,
    *,
    engine_mode: str = "auto",
    lab_profile: dict | None = None,
) -> tuple[str, dict]:
    """Execute via explicit engine mode ('auto', 'nautilus', or 'stdlib-reference')."""
    if engine_mode not in {"auto", "nautilus", "stdlib-reference"}:
        raise ValueError(f"unsupported engine_mode: {engine_mode}")
    if lab_profile is not None:
        if engine_mode != "stdlib-reference":
            raise ValueError("research execution profile requires the standard-library reference")
        from azworxquant.v6.strategy_execution import replay_lab

        result, feature_seconds = replay_lab(slice_ticks, strategy, **lab_profile)
        return "stdlib-reference-lab-v1", {**result, "feature_seconds": feature_seconds}
    has_nautilus = importlib.util.find_spec("nautilus_trader") is not None
    if engine_mode == "nautilus" and not has_nautilus:
        raise RuntimeError("nautilus_trader is not installed; cannot satisfy explicit --engine nautilus")
    if engine_mode != "stdlib-reference" and has_nautilus and strategy in {"S0", "S1"}:
        from azworxquant.v6.backtest import _run as nautilus_run

        equity_points: list[dict] = []
        result = nautilus_run(
            strategy,
            False,
            None,
            None,
            rc10=False,
            dataset=slice_ticks,
            on_equity=lambda quote, eq, dd, _open: equity_points.append({"utc": quote.event_utc.isoformat(), "equity": float(eq), "drawdown": float(dd)}),
        )
        return "nautilus-1.231.0-reference", {
            "replay": result,
            "metrics": {
                "net_pnl_usd": result["net_pnl_usd"],
                "drawdown_usd": result["max_drawdown_usd"],
                "closed_trades": result.get("closed_trades", 0),
                "rejections": sum(1 for o in result["orders"] if o["status"] == "denied"),
            },
            "equity": equity_points,
        }

    cash = Decimal(START_CASH)
    peak = cash
    max_dd = Decimal("0.00")
    agg = CandleAggregator()
    ema = EmaCross()
    policy = RiskPolicy()
    fills: list[dict] = []
    orders: list[dict] = []
    equity: list[dict] = []
    position_price: Decimal | None = None
    closed_trades = 0
    rejections = 0
    entries = 0
    ob_times = {e.available_at for e in structures if e.kind == "order_block"}

    for q in slice_ticks:
        closed = agg.add(q)
        if not closed:
            continue
        sig = ema.signal(closed) if strategy != "S0" else None
        bar = closed[-1]
        if strategy == "S2" and sig == "entry" and bar.available_at not in ob_times and len(ob_times) > 0:
            sig = None

        if sig == "entry" and position_price is None:
            denial = policy.entry_denial(q, cash, entries, False)
            if denial:
                orders.append({"signal_utc": bar.available_at.isoformat(), "status": "denied", "denial": denial})
                rejections += 1
            else:
                position_price = q.ask + policy.slippage
                cash -= policy.fee
                entries += 1
                fills.append({"utc": bar.available_at.isoformat(), "side": "BUY", "price": str(position_price), "fee": str(policy.fee)})
        elif sig == "exit" and position_price is not None:
            exit_price = q.bid - policy.slippage
            cash += (exit_price - position_price) - policy.fee
            closed_trades += 1
            position_price = None
            fills.append({"utc": bar.available_at.isoformat(), "side": "SELL", "price": str(exit_price), "fee": str(policy.fee)})

        mark_equity = cash + ((q.bid - position_price) if position_price is not None else Decimal("0"))
        policy.observe(mark_equity)
        peak = max(peak, mark_equity)
        dd = peak - mark_equity
        max_dd = max(max_dd, dd)
        if bar.minutes == 1:
            equity.append({"utc": bar.available_at.isoformat(), "equity": float(mark_equity), "drawdown": float(dd)})

    net_pnl = cash - Decimal(START_CASH)
    return "stdlib-scalping-reference", {
        "replay": {
            "strategy": strategy,
            "synthetic": True,
            "cash_usd": str(cash.quantize(Decimal("0.01"))),
            "net_pnl_usd": str(net_pnl.quantize(Decimal("0.01"))),
            "max_drawdown_usd": str(max_dd.quantize(Decimal("0.01"))),
            "fills": fills,
            "orders": orders,
        },
        "metrics": {
            "net_pnl_usd": str(net_pnl.quantize(Decimal("0.01"))),
            "drawdown_usd": str(max_dd.quantize(Decimal("0.01"))),
            "closed_trades": closed_trades,
            "rejections": rejections,
        },
        "equity": equity,
    }


def build_fixture_ledger(
    ledger_path: Path,
    fixture_path: Path = DEFAULT_FIXTURE,
    *,
    engine_mode: str = "auto",
    require_approved_fixture: bool = True,
    analytical_backend: str = "reference",
    terminal_development: bool = False,
) -> dict:
    """Build a verified research ledger from authorized synthetic XAU/USD fixtures."""
    raw = fixture_path.read_bytes()
    dataset_sha = checksum(raw)
    is_approved_synthetic = dataset_sha in APPROVED_SYNTHETIC_FIXTURE_HASHES
    if require_approved_fixture and not is_approved_synthetic:
        raise ValueError(f"unapproved synthetic fixture hash: {dataset_sha}")
    if terminal_development and not is_approved_synthetic:
        raise ValueError("terminal development requires the pinned synthetic fixture")
    ticks = parse_fixture(raw)
    agg = CandleAggregator()
    bars = [b for q in ticks for b in agg.add(q) if b.minutes == 1]
    if analytical_backend != "reference":
        if not is_approved_synthetic:
            raise ValueError("accelerated fixture aggregation requires an approved synthetic dataset")
        from azworxquant.v6.analytical_ticks import fixture_bars
        candidate = fixture_bars(ticks, analytical_backend)
        if candidate != bars:
            raise ValueError("analytical candle parity failed; research input rejected")
        bars = candidate
    ms = MarketStructure(1, order_blocks=True)
    structures = [e for b in bars for e in ms.add(b)]

    v6_dir = Path(__file__).resolve().parent
    code_sha = checksum(
        b"".join(
            (v6_dir / name).read_bytes()
            for name in ("scalping.py", "candles.py", "structure.py", "runtime.py")
        )
    )

    q1, q2, q3 = len(ticks) // 4, len(ticks) // 2, (3 * len(ticks)) // 4
    windows: dict[str, tuple[tuple[QuoteTick, ...], tuple[QuoteTick, ...]]] = {
        "window-a": (ticks[:q1] or ticks, ticks[q1:q2] or ticks),
        "window-b": (ticks[q2:q3] or ticks, ticks[q3:] or ticks),
    }

    def _insert(
        db: sqlite3.Connection,
        strategy: str,
        partition: str,
        split_name: str,
        slice_ticks: tuple[QuoteTick, ...],
    ) -> str:
        engine_name, sim = _run_reference_slice(slice_ticks, structures, strategy, engine_mode=engine_mode)
        start_utc = slice_ticks[0].event_utc
        end_utc = slice_ticks[-1].event_utc
        slice_bars = [
            {
                "start": b.start.isoformat(),
                "available_at": b.available_at.isoformat(),
                "open": str(b.open),
                "high": str(b.high),
                "low": str(b.low),
                "close": str(b.close),
            }
            for b in bars
            if b.start >= start_utc and b.available_at <= end_utc
        ]
        slice_structures = [
            {
                "kind": e.kind,
                "direction": e.direction,
                "minutes": e.minutes,
                "available_at": e.available_at.isoformat(),
            }
            for e in structures
            if e.available_at <= end_utc
        ]
        manifest = {
            "strategy": strategy,
            "scenario": "baseline",
            "partition": partition,
            "dataset": {"sha256": dataset_sha},
            "split": split_name,
            "engine": engine_name,
            "code_sha256": code_sha,
            "configuration": {"synthetic": True, "fixture": fixture_path.name},
        }
        evidence = {
            **sim,
            "bars": slice_bars,
            "structure": slice_structures,
        }
        man_json = encode(manifest)
        ev_json = encode(evidence)
        run_id = checksum(man_json.encode())
        digest = checksum(encode([man_json, ev_json]).encode())
        db.execute("INSERT OR IGNORE INTO simulation_run VALUES (?, ?, ?, ?)", (run_id, man_json, ev_json, "completed"))
        db.execute("INSERT OR IGNORE INTO simulation_integrity VALUES (?, ?)", (run_id, digest))
        return run_id

    runs: dict[str, str] = {}
    with closing(sqlite3.connect(ledger_path)) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS simulation_run (id TEXT PRIMARY KEY, manifest TEXT NOT NULL, evidence TEXT NOT NULL, status TEXT NOT NULL)")
        db.execute("CREATE TABLE IF NOT EXISTS simulation_integrity (run_id TEXT PRIMARY KEY, digest TEXT NOT NULL)")
        for win_name, (dev_ticks, hold_ticks) in windows.items():
            runs[f"S0:{win_name}:holdout"] = _insert(db, "S0", "holdout", win_name, hold_ticks)
            runs[f"S1:{win_name}:holdout"] = _insert(db, "S1", "holdout", win_name, hold_ticks)
            runs[f"S1:{win_name}:dev"] = _insert(db, "S1", "development", win_name, dev_ticks)
            if terminal_development:
                runs[f"S0:{win_name}:dev"] = _insert(db, "S0", "development", win_name, dev_ticks)
                if engine_mode == "stdlib-reference":
                    runs[f"S2:{win_name}:dev"] = _insert(db, "S2", "development", win_name, dev_ticks)

    return {
        "dataset_sha256": dataset_sha,
        "approved_synthetic_fixture": is_approved_synthetic,
        "code_sha256": code_sha,
        "ticks": len(ticks),
        "bars": len(bars),
        "structures": len(structures),
        "engine_parity_note": (
            "nautilus-1.231.0-reference"
            if importlib.util.find_spec("nautilus_trader") is not None and engine_mode != "stdlib-reference"
            else "stdlib-scalping-reference (simplified stdlib reference; not a parity substitute for NautilusTrader 1.231.0)"
        ),
        "limitation": "synthetic_128_tick_fixture_insufficient_for_20_date_30_trade_gate",
        "runs": runs,
    }


def _atomic_write_derived(path: Path, data: bytes) -> None:
    """Atomically write or update a derived report/dashboard without mutating immutable market data."""
    _validate_external_path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def _extract_dev_evidence(ledger_path: Path, observation_id: str, *, macro_ledger=None) -> dict:
    """Extract verified development-partition evidence from the simulation ledger without holdout data."""
    with closing(sqlite3.connect(ledger_path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        manifest, obs = read_completed(db, observation_id)
    if manifest.get("partition") != "development":
        raise ValueError("council role evidence must come strictly from the development partition")
    bars = obs.get("bars", [])
    structures = obs.get("structure", [])
    kind_counts: dict[str, int] = {}
    direction_counts: dict[str, int] = {}
    for item in structures:
        kind = str(item.get("kind", "unknown"))
        direction = str(item.get("direction", "unknown"))
        kind_counts[kind] = kind_counts.get(kind, 0) + 1
        direction_counts[direction] = direction_counts.get(direction, 0) + 1
    price_range = (
        {"first_close": bars[0]["close"], "last_close": bars[-1]["close"],
         "previous_close": bars[-2]["close"] if len(bars) > 1 else None}
        if bars
        else {}
    )
    evidence = {
        "partition": "development",
        "approved_synthetic_observation": (
            manifest.get("dataset", {}).get("sha256") in APPROVED_SYNTHETIC_FIXTURE_HASHES
            and manifest.get("configuration", {}).get("synthetic") is True
            and obs.get("replay", {}).get("synthetic") is True
        ),
        "split": manifest.get("split"),
        "engine": manifest.get("engine"),
        "bars_count": len(bars),
        "price_range": price_range,
        "structure_summary": {
            "total": len(structures),
            "by_kind": kind_counts,
            "by_direction": direction_counts,
        },
        "dev_metrics": dict(obs.get("metrics", {})),
        "fills_count": len(obs.get("replay", {}).get("fills", [])),
        "orders_denied_count": len(obs.get("replay", {}).get("orders", [])),
    }
    if macro_ledger is not None and bars and evidence["approved_synthetic_observation"]:
        from azworxquant.v6.macro import analyst_evidence, snapshot, verified_fixture_as_of

        cutoff = max(bar["available_at"] for bar in bars)
        evidence["macro"] = analyst_evidence(snapshot(verified_fixture_as_of(macro_ledger, cutoff), cutoff))
    return evidence


def run_research_pipeline(
    *,
    ledger_path: Path,
    registry_path: Path,
    memory_path: Path,
    vault_dir: Path,
    cycles: list[dict],
    journal_path: Path | None = None,
    dashboard_out: Path | None = None,
    summary_out: Path | None = None,
    bundle_bytes: bytes | None = None,
    license_bytes: bytes | None = None,
    provider=None,
    async_council: bool = False,
    max_workers: int = 1,
    forecast_lab: tuple[Path, str] | None = None,
    macro_ledger=None,
) -> dict:
    """Execute end-to-end research cycles using dev-only observations for proposals."""
    _validate_external_path(memory_path, ledger_path, registry_path)
    _validate_external_path(vault_dir, ledger_path, registry_path)

    active_provider = provider or UniversalAIProvider(AIProviderConfig(provider_name="offline-deterministic"))
    if macro_ledger is not None and provider is not None:
        raise ValueError("fixture macro council is deterministic only")
    lab_summary = None
    if forecast_lab is not None:
        from azworxquant.v6.forecast_lab import council_forecast_evidence, read_benchmark

        lab_path, lab_id = forecast_lab
        with closing(sqlite3.connect(lab_path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            lab_report = read_benchmark(db, lab_id)
        if lab_report is None:
            raise ValueError("forecast benchmark not found")
        lab_summary = council_forecast_evidence(lab_report)
    cycle_results = []
    for spec in cycles:
        obs_id = spec.get("observation_id")
        if obs_id is None:
            raise ValueError("development-only observation_id is required for hypothesis generation")
        exp_id, record = council_cycle(
            ledger_path,
            registry_path,
            spec["champion_id"],
            spec["challenger_id"],
            journal=journal_path,
            observation_id=obs_id,
        )
        dataset_sha = record["record"]["dataset"]
        dev_ev = _extract_dev_evidence(ledger_path, obs_id, macro_ledger=macro_ledger)
        is_approved = (
            dataset_sha in APPROVED_SYNTHETIC_FIXTURE_HASHES and dev_ev["approved_synthetic_observation"]
        )
        if lab_summary is not None and is_approved:
            dev_ev["forecast_lab"] = lab_summary
        if isinstance(active_provider, AIGateway) and is_approved:
            active_provider.register_development_observation(exp_id, dataset_sha, dev_ev)
        if async_council:
            council_out = run_async_research_council(
                memory_path,
                exp_id,
                record,
                provider=active_provider,
                synthetic_authorized=is_approved,
                provenance_source="approved-synthetic-fixture" if is_approved else "unapproved-custom-fixture",
                dev_evidence=dev_ev,
                max_workers=max_workers,
            )
        else:
            council_out = run_structured_council(
                memory_path,
                exp_id,
                record,
                provider=active_provider,
                synthetic_authorized=is_approved,
                provenance_source="approved-synthetic-fixture" if is_approved else "unapproved-custom-fixture",
                dev_evidence=dev_ev,
            )
        proposal = propose_next_hypothesis(
            memory_path,
            record["propose"]["strategy_candidate"],
            record["record"]["dataset"],
        )
        cycle_entry = {
            "experiment_id": exp_id,
            "council_run_id": council_out["council_run_id"],
            "execution_mode": council_out.get("execution_mode", "deterministic-fallback"),
            "execution_mode_counts": council_out.get("execution_mode_counts", {}),
            "role_execution_modes": council_out.get("role_execution_modes", {}),
            "strategy": record["propose"]["strategy_candidate"],
            "prior_episodes_retrieved": len(council_out["prior_episode_ids"]),
            "prior_episode_ids": council_out["prior_episode_ids"],
            "evaluator_status": record["propose"]["status"],
            "proposal": proposal,
        }
        if "telemetry" in council_out:
            cycle_entry["telemetry"] = council_out["telemetry"]
        cycle_results.append(cycle_entry)

    with closing(sqlite3.connect(registry_path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        verified_reg = list(verified_experiments(db))

    graph = build_knowledge_graph(memory_path)
    vault_info = export_obsidian_vault(memory_path, vault_dir)
    lessons = verified_lessons(memory_path)
    council_runs = verified_council_runs(memory_path)
    bench = benchmark_retrieval(memory_path, iterations=25)

    summary_written = None
    if summary_out is not None:
        _atomic_write_derived(summary_out, export_learning_summary(memory_path).encode("utf-8"))
        summary_written = str(summary_out)

    provider_summary = (
        active_provider.config.public_summary()
        if hasattr(active_provider, "config")
        else {"provider_name": getattr(active_provider, "provider_id", "custom")}
    )
    provider_summary["last_execution_mode"] = (
        cycle_results[-1]["execution_mode"] if cycle_results else "none"
    )
    provider_summary["execution_mode_counts"] = (
        cycle_results[-1].get("execution_mode_counts", {}) if cycle_results else {}
    )
    provider_summary["external_inference_succeeded"] = any(
        c.get("execution_mode_counts", {}).get("external-ai", 0) > 0 for c in cycle_results
    )
    provider_summary["all_roles_external_ai"] = bool(cycle_results) and all(
        c["execution_mode"] == "external-ai" for c in cycle_results
    )
    provider_usage = (
        active_provider.usage_report()
        if hasattr(active_provider, "usage_report")
        else {"provider": getattr(active_provider, "provider_id", "custom"), "requests_used": 0, "errors": []}
    )

    if isinstance(active_provider, AIGateway):
        provider_summary["gateway_usage"] = provider_usage
        provider_summary["paid_usage_permitted"] = active_provider.paid_usage_authorized
        provider_summary["fallback_policy"] = "explicit same-tier routes; deterministic"
    dashboard_written = None
    if dashboard_out is not None and bundle_bytes is not None and license_bytes is not None:
        _validate_external_path(dashboard_out)
        compare_ids = [c["challenger_id"] for c in cycles]
        html_bytes = render_dashboard(
            ledger_path,
            cycles[0]["champion_id"],
            bundle_bytes,
            license_bytes,
            compare=compare_ids,
            journal=journal_path,
            registry=registry_path,
            memory=memory_path,
            provider_status=provider_summary,
        )
        _atomic_write_derived(dashboard_out, html_bytes)
        dashboard_written = str(dashboard_out)

    return {
        "ai_readiness": local_ai_readiness(),
        "provider_config": provider_summary,
        "provider_usage": provider_usage,
        "cycles": cycle_results,
        "verified_registry_count": len(verified_reg),
        "verified_lessons_count": len(lessons),
        "verified_council_runs_count": len(council_runs),
        "knowledge_graph_nodes": len(graph.nodes),
        "knowledge_graph_edges": sum(len(v) for v in graph.edges.values()),
        "vault": vault_info,
        "summary": summary_written,
        "retrieval_benchmark": bench,
        "dashboard": dashboard_written,
    }


def _build_provider_from_args(provider_config_path: Path | None, *, paid_authorized=False):
    if provider_config_path is None:
        return UniversalAIProvider(AIProviderConfig(provider_name="offline-deterministic"))
    with provider_config_path.open("rb") as handle:
        raw = handle.read(262145)
    if len(raw) > 262144:
        raise ValueError("provider configuration too large")
    data = strict_json(raw)
    if not isinstance(data, dict):
        raise ValueError("expected provider configuration object")
    if "schema_version" in data:
        return AIGateway(parse_registry(data), paid_authorized=paid_authorized)
    return UniversalAIProvider(AIProviderConfig(**data))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--demo", action="store_true", help="Run 2-cycle synthetic fixture research demo")
    parser.add_argument("--output-dir", type=Path, help="Persistent external directory for artifacts")
    parser.add_argument("--fixture", type=Path, default=DEFAULT_FIXTURE)
    parser.add_argument("--bundle", type=Path, help="Path to verified Lightweight Charts 5.3.0 bundle JS")
    parser.add_argument("--license", type=Path, help="Path to Lightweight Charts 5.3.0 LICENSE")
    parser.add_argument("--forecast-lab", type=Path, help="Sealed development benchmark journal")
    parser.add_argument("--forecast-lab-run", help="Verified development benchmark ID")
    parser.add_argument("--provider-config", type=Path, help="Path to AIProviderConfig JSON file")
    parser.add_argument("--analytical-backend", choices=("reference", "polars", "duckdb"),
                        default="reference", help="Verify optional analytical candle parity")
    parser.add_argument("--engine", choices=("auto", "nautilus", "stdlib-reference"), default="auto")
    parser.add_argument("--test-connection", action="store_true", help="Run provider health check")
    parser.add_argument("--discover-models", action="store_true", help="Discover models from provider")
    parser.add_argument("--validate-provider-config", action="store_true", help="Validate locally without network")
    parser.add_argument("--authorize-paid-inference", action="store_true", help="Authorize configured paid budget for this session")
    parser.add_argument("--provider-usage", metavar="PROFILE_ID", help="Read supported account allowance")
    parser.add_argument("--verify-provider-models", action="store_true", help="Run configured model discovery before demo")
    args = parser.parse_args()
    if bool(args.forecast_lab) != bool(args.forecast_lab_run):
        parser.error("forecast-lab and forecast-lab-run must be supplied together")
    lab_link = (args.forecast_lab, args.forecast_lab_run) if args.forecast_lab else None

    try:
        provider = _build_provider_from_args(args.provider_config, paid_authorized=args.authorize_paid_inference)
    except (TypeError, ValueError, KeyError, OSError):
        parser.error("invalid or unreadable provider configuration")
    if args.validate_provider_config:
        print(json.dumps(provider.config.public_summary(), indent=2))
        return
    if args.provider_usage:
        if not isinstance(provider, AIGateway) or args.provider_usage not in provider.config.providers:
            parser.error("provider-usage requires a configured v2 profile ID")
        report = provider.fetch_provider_usage(args.provider_usage)
        print(json.dumps(report, indent=2))
        if report["status"] != "available":
            raise SystemExit(1)
        return
    if args.verify_provider_models:
        if not isinstance(provider, AIGateway) or not provider.discover_models()["ok"]:
            parser.error("gateway model discovery failed")
        for profile in provider.config.providers.values():
            if profile.is_go and profile.enabled:
                provider.fetch_provider_usage(profile.id)
    if args.discover_models:
        disc = provider.discover_models()
        print(json.dumps(disc, indent=2))
        if not disc["ok"]:
            raise SystemExit(1)
        return
    if args.test_connection:
        health = provider.health_check()
        print(json.dumps({"health": health, "config": provider.config.public_summary()}, indent=2))
        if not health["reachable"]:
            raise SystemExit(1)
        return

    if not args.demo and args.output_dir is None:
        parser.error("Provide --demo, --output-dir, --discover-models, or --test-connection")

    def _run_in(root: Path, persist_dashboard: bool) -> dict:
        ledger = root / "ledger.sqlite"
        seeded = build_fixture_ledger(ledger, args.fixture, engine_mode=args.engine,
                                      analytical_backend=args.analytical_backend)
        runs = seeded["runs"]
        cycles = [
            {"champion_id": runs["S0:window-a:holdout"], "challenger_id": runs["S1:window-a:holdout"], "observation_id": runs["S1:window-a:dev"]},
            {"champion_id": runs["S0:window-b:holdout"], "challenger_id": runs["S1:window-b:holdout"], "observation_id": runs["S1:window-b:dev"]},
        ]
        summary = run_research_pipeline(
            ledger_path=ledger,
            registry_path=root / "registry.sqlite",
            memory_path=root / "memory.sqlite",
            vault_dir=root / "vault",
            cycles=cycles,
            summary_out=root / "research_summary.md",
            dashboard_out=(root / "dashboard.html") if (persist_dashboard and args.bundle and args.license) else None,
            bundle_bytes=args.bundle.read_bytes() if (persist_dashboard and args.bundle) else None,
            license_bytes=args.license.read_bytes() if (persist_dashboard and args.license) else None,
            provider=provider,
            async_council=isinstance(provider, AIGateway),
            max_workers=7 if isinstance(provider, AIGateway) else 1,
            forecast_lab=lab_link,
        )
        return {"fixture": {"ticks": seeded["ticks"], "bars": seeded["bars"], "structures": seeded["structures"]}, **summary}

    if args.output_dir is not None:
        root = args.output_dir.resolve()
        _validate_external_path(root)
        root.mkdir(parents=True, exist_ok=True)
        print(json.dumps(_run_in(root, True), indent=2))
        return

    with tempfile.TemporaryDirectory() as tmp:
        print(json.dumps(_run_in(Path(tmp), False), indent=2))


if __name__ == "__main__":
    main()
