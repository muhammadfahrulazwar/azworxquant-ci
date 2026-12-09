"""Deterministic episodic memory and continuous learning integration for V6.1 Mission 08.

Builds on the frozen council evaluator and external registry without modifying
strategy execution, risk limits, or promotion gates. Pure-stdlib core with
optional psutil RSS measurement.
"""

from contextlib import closing
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
import sqlite3
import time
import tracemalloc

from azworxquant.market_data.core import checksum
from azworxquant.v6.council import verified_experiments
from azworxquant.v6.ledger import encode
from azworxquant.v6.tick_import import REPO

LEARNING_SCHEMA_VERSION = "v6.1-mission09-v1"
REQUIRED_OPINION_KEYS = ("role", "provider", "summary", "prior_episode_count", "limits_mutable")


def _validate_external_path(path: Path, *forbidden: Path | None) -> Path:
    resolved = path.resolve()
    if resolved.is_relative_to(REPO):
        raise ValueError("learning memory store must be separate and outside the repository")
    for other in forbidden:
        if other is not None and resolved == other.resolve():
            raise ValueError("learning memory store must not collide with ledger or registry")
    return resolved


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def init_memory_db(memory_path: Path) -> Path:
    """Initialize the external SQLite episodic & semantic memory database."""
    resolved = _validate_external_path(memory_path)
    resolved.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(resolved)) as db, db:
        db.execute(
            """CREATE TABLE IF NOT EXISTS episodes (
                episode_id TEXT PRIMARY KEY,
                experiment_id TEXT NOT NULL UNIQUE,
                dataset_sha256 TEXT NOT NULL,
                strategy TEXT NOT NULL,
                status TEXT NOT NULL,
                regime_tag TEXT NOT NULL,
                lesson TEXT NOT NULL,
                contradiction TEXT,
                prediction_mae REAL,
                baseline_mae REAL,
                net_pnl_usd TEXT NOT NULL,
                drawdown_usd TEXT NOT NULL,
                rollback_reference TEXT NOT NULL,
                created_utc TEXT NOT NULL,
                payload TEXT NOT NULL
            )"""
        )
        db.execute(
            """CREATE TABLE IF NOT EXISTS lessons (
                lesson_key TEXT PRIMARY KEY,
                strategy TEXT NOT NULL,
                regime_tag TEXT NOT NULL,
                lesson TEXT NOT NULL,
                occurrence_count INTEGER NOT NULL,
                first_seen_utc TEXT NOT NULL,
                last_seen_utc TEXT NOT NULL,
                latest_episode_id TEXT NOT NULL,
                digest TEXT NOT NULL
            )"""
        )
        db.execute(
            """CREATE TABLE IF NOT EXISTS council_runs (
                council_run_id TEXT PRIMARY KEY,
                experiment_id TEXT NOT NULL UNIQUE,
                provider TEXT NOT NULL,
                prior_episode_ids TEXT NOT NULL,
                opinions_json TEXT NOT NULL,
                created_utc TEXT NOT NULL,
                digest TEXT NOT NULL
            )"""
        )
    return resolved


def _classify_regime(record: dict) -> tuple[str, str | None]:
    status = record["propose"]["status"]
    pred = record["observe"].get("prediction", {})
    model_mae = pred.get("model_mae")
    baseline_mae = pred.get("baseline_mae")
    contradiction = record["reflect"].get("contradiction")

    if (
        model_mae is not None
        and baseline_mae is not None
        and model_mae < baseline_mae
        and status != "review-only"
    ):
        return "forecast-vs-pnl-divergence", (
            contradiction or "Lower forecast error does not authorize strategy promotion."
        )
    if status == "unvalidated":
        return "synthetic-or-insufficient-evidence", contradiction
    if status == "rejected":
        return "drawdown-or-pnl-rejection", contradiction
    return "review-ready-candidate", contradiction


def _canonical_episode_payload(experiment_id: str, record: dict) -> tuple[str, str, str, str | None]:
    strategy = record["propose"]["strategy_candidate"]
    status = record["propose"]["status"]
    dataset_sha256 = record["record"]["dataset"]
    challenger_metrics = record["evaluate"]["challenger"]
    pred = record["observe"].get("prediction", {})
    regime_tag, contradiction = _classify_regime(record)
    lesson = record["reflect"]["lesson"]
    rollback_ref = record["validate"]["rollback_reference"]

    canonical = {
        "schema": LEARNING_SCHEMA_VERSION,
        "experiment_id": experiment_id,
        "dataset_sha256": dataset_sha256,
        "strategy": strategy,
        "status": status,
        "regime_tag": regime_tag,
        "lesson": lesson,
        "contradiction": contradiction,
        "prediction_mae": pred.get("model_mae"),
        "baseline_mae": pred.get("baseline_mae"),
        "net_pnl_usd": str(challenger_metrics["net_pnl_usd"]),
        "drawdown_usd": str(challenger_metrics["drawdown_usd"]),
        "rollback_reference": rollback_ref,
    }
    payload = encode(canonical)
    episode_id = checksum(payload.encode())
    return episode_id, payload, regime_tag, contradiction


def verified_episodes(memory_path: Path) -> list[dict]:
    """Read and cryptographically verify all episodes from the external memory DB."""
    resolved = _validate_external_path(memory_path)
    with closing(sqlite3.connect(resolved.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        rows = db.execute(
            "SELECT episode_id, experiment_id, dataset_sha256, strategy, status, "
            "regime_tag, lesson, contradiction, prediction_mae, baseline_mae, "
            "net_pnl_usd, drawdown_usd, rollback_reference, created_utc, payload "
            "FROM episodes ORDER BY episode_id"
        ).fetchall()
    verified = []
    for row in rows:
        (
            ep_id, exp_id, ds_sha, strategy, status, regime_tag, lesson,
            contradiction, pred_mae, base_mae, net_pnl, drawdown, rollback_ref,
            created_utc, payload,
        ) = row
        if checksum(payload.encode()) != ep_id:
            raise ValueError(f"memory episode integrity mismatch for {ep_id}")
        obj = json.loads(payload)
        expected = (
            obj.get("experiment_id"), obj.get("dataset_sha256"), obj.get("strategy"),
            obj.get("status"), obj.get("regime_tag"), obj.get("lesson"),
            obj.get("contradiction"), obj.get("prediction_mae"), obj.get("baseline_mae"),
            obj.get("net_pnl_usd"), obj.get("drawdown_usd"), obj.get("rollback_reference"),
        )
        actual = (
            exp_id, ds_sha, strategy, status, regime_tag, lesson,
            contradiction, pred_mae, base_mae, net_pnl, drawdown, rollback_ref,
        )
        if expected != actual:
            raise ValueError(f"memory episode field mismatch for {ep_id}")
        verified.append({
            "episode_id": ep_id,
            "experiment_id": exp_id,
            "dataset_sha256": ds_sha,
            "strategy": strategy,
            "status": status,
            "regime_tag": regime_tag,
            "lesson": lesson,
            "contradiction": contradiction,
            "prediction_mae": pred_mae,
            "baseline_mae": base_mae,
            "net_pnl_usd": net_pnl,
            "drawdown_usd": drawdown,
            "rollback_reference": rollback_ref,
            "created_utc": created_utc,
        })
    return verified


def ingest_experiment(
    memory_path: Path,
    experiment_id: str,
    record: dict,
    *,
    created_utc: str | None = None,
) -> dict:
    """Verify experiment identity and idempotently ingest into episodic & semantic memory."""
    expected_exp_id = checksum(encode(record).encode())
    if experiment_id != expected_exp_id:
        raise ValueError("experiment integrity mismatch: experiment_id does not match canonical record")

    resolved = init_memory_db(memory_path)
    timestamp = created_utc or _utc_now_iso()
    episode_id, payload, regime_tag, contradiction = _canonical_episode_payload(experiment_id, record)

    strategy = record["propose"]["strategy_candidate"]
    status = record["propose"]["status"]
    dataset_sha256 = record["record"]["dataset"]
    challenger_metrics = record["evaluate"]["challenger"]
    pred = record["observe"].get("prediction", {})
    lesson = record["reflect"]["lesson"]
    rollback_ref = record["validate"]["rollback_reference"]
    lesson_key = checksum(f"{strategy}:{regime_tag}:{lesson}".encode())

    with closing(sqlite3.connect(resolved)) as db, db:
        existing = db.execute(
            "SELECT episode_id, payload FROM episodes WHERE experiment_id = ?",
            (experiment_id,),
        ).fetchone()
        if existing is not None:
            if existing[0] != episode_id or existing[1] != payload:
                raise ValueError("conflicting duplicate experiment_id")
            return {"episode_id": existing[0], "inserted": False, "regime_tag": regime_tag}

        db.execute(
            """INSERT INTO episodes (
                episode_id, experiment_id, dataset_sha256, strategy, status,
                regime_tag, lesson, contradiction, prediction_mae, baseline_mae,
                net_pnl_usd, drawdown_usd, rollback_reference, created_utc, payload
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                episode_id,
                experiment_id,
                dataset_sha256,
                strategy,
                status,
                regime_tag,
                lesson,
                contradiction,
                pred.get("model_mae"),
                pred.get("baseline_mae"),
                str(challenger_metrics["net_pnl_usd"]),
                str(challenger_metrics["drawdown_usd"]),
                rollback_ref,
                timestamp,
                payload,
            ),
        )
        existing_lesson = db.execute(
            "SELECT occurrence_count, first_seen_utc FROM lessons WHERE lesson_key = ?",
            (lesson_key,),
        ).fetchone()
        if existing_lesson is None:
            occ_count, first_seen = 1, timestamp
        else:
            occ_count, first_seen = existing_lesson[0] + 1, existing_lesson[1]
        lesson_digest = checksum(
            encode([lesson_key, strategy, regime_tag, lesson, occ_count, first_seen, timestamp, episode_id]).encode()
        )
        db.execute(
            """INSERT INTO lessons (
                lesson_key, strategy, regime_tag, lesson, occurrence_count,
                first_seen_utc, last_seen_utc, latest_episode_id, digest
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(lesson_key) DO UPDATE SET
                occurrence_count = excluded.occurrence_count,
                last_seen_utc = excluded.last_seen_utc,
                latest_episode_id = excluded.latest_episode_id,
                digest = excluded.digest""",
            (
                lesson_key,
                strategy,
                regime_tag,
                lesson,
                occ_count,
                first_seen,
                timestamp,
                episode_id,
                lesson_digest,
            ),
        )
    return {"episode_id": episode_id, "inserted": True, "regime_tag": regime_tag}


def sync_from_registry(memory_path: Path, registry_path: Path) -> list[dict]:
    """Read verified experiments via council.verified_experiments and ingest them."""
    _validate_external_path(memory_path, registry_path)
    reg_resolved = _validate_external_path(registry_path)
    with closing(sqlite3.connect(reg_resolved.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        verified = list(verified_experiments(db))
    results = []
    for item in verified:
        exp_id = item["id"]
        record = {k: v for k, v in item.items() if k != "id"}
        results.append(ingest_experiment(memory_path, exp_id, record))
    return results


def museum_of_failures(memory_path: Path, *, strategy: str | None = None) -> list[dict]:
    """Return verified rejected or unvalidated episodes."""
    episodes = verified_episodes(memory_path)
    return [
        {
            "episode_id": ep["episode_id"],
            "experiment_id": ep["experiment_id"],
            "dataset_sha256": ep["dataset_sha256"],
            "strategy": ep["strategy"],
            "status": ep["status"],
            "regime_tag": ep["regime_tag"],
            "contradiction": ep["contradiction"],
            "rollback_reference": ep["rollback_reference"],
        }
        for ep in episodes
        if ep["status"] in ("rejected", "unvalidated")
        and (strategy is None or ep["strategy"] == strategy)
    ]


def propose_next_hypothesis(
    memory_path: Path,
    strategy: str,
    dataset_sha256: str,
) -> dict:
    """Propose a research-only next step separating rejected vs unvalidated runs."""
    failures = museum_of_failures(memory_path, strategy=strategy)
    matching = [f for f in failures if f["dataset_sha256"] == dataset_sha256]
    rejected = [f for f in matching if f["status"] == "rejected"]
    unvalidated = [f for f in matching if f["status"] == "unvalidated"]
    if rejected:
        latest = rejected[-1]
        return {
            "strategy": strategy,
            "dataset_sha256": dataset_sha256,
            "decision": "blocked-repeat",
            "reason": f"prior rejected hypothesis ({latest['regime_tag']}) recorded on this dataset",
            "prior_episode_id": latest["episode_id"],
            "approval": "human-only",
            "active_strategy_changed": False,
            "limits_mutable": False,
        }
    if unvalidated:
        latest = unvalidated[-1]
        return {
            "strategy": strategy,
            "dataset_sha256": dataset_sha256,
            "decision": "requires-real-data-validation",
            "reason": f"prior unvalidated run ({latest['regime_tag']}) on this dataset; re-test permitted only with authorized unseen data",
            "prior_episode_id": latest["episode_id"],
            "approval": "human-only",
            "active_strategy_changed": False,
            "limits_mutable": False,
        }
    return {
        "strategy": strategy,
        "dataset_sha256": dataset_sha256,
        "decision": "eligible-for-human-review",
        "reason": "no prior failure or unvalidated block on this dataset",
        "prior_episode_id": None,
        "approval": "human-only",
        "active_strategy_changed": False,
        "limits_mutable": False,
    }


class OfflineRuleCouncilProvider:
    """Deterministic role-specific research analyst grounded in verified evidence and prior memory."""

    provider_id = "offline-rule-council-v2"

    def synthesize(self, role: str, context: dict) -> dict:
        rec = context["record"]
        obs = rec["observe"]
        pred = obs.get("prediction", {})
        prior = context.get("prior_episodes", [])
        prior_rejected = [p for p in prior if p["status"] == "rejected"]
        prior_unval = [p for p in prior if p["status"] == "unvalidated"]

        lab = context.get("dev_evidence", {}).get("strategy_lab")
        if lab is not None and rec.get("workflow") == "strategy-lab-development":
            first = lab["run_ids"][0][:12]
            notes = {
                "MacroAnalyst": "Independent macro evidence is unavailable for this fixture.",
                "StructureAnalyst": "The comparator uses existing causal BOS and CHoCH events.",
                "PredictionAnalyst": "No resolved forecast is admitted for this experiment.",
                "RiskReviewer": f"Development runs recorded {lab['denials']} risk denials under fixed limits.",
                "ChallengerProposer": "Compare a bounded mean-reversion grid with cash and EMA under matched costs.",
                "Evaluator": f"Earlier development runs include {lab['losses']} losses and {lab['inactive']} inactive trials.",
                "ReflectionArchivist": "Record inactivity and losses as synthetic research lessons.",
            }
            return {
                "role": role, "provider": self.provider_id, "execution_mode": "deterministic-fallback",
                "summary": f"{notes[role]} Development evidence {first}.",
                "prior_episode_count": len(prior), "limits_mutable": False,
            }

        if role == "MacroAnalyst":
            evidence = context.get("dev_evidence", {}).get("macro")
            summary = ("Macroeconomic evidence unavailable." if not evidence or not evidence["observations"] else
                       f"Synthetic macro evidence as of {evidence['as_of']}. "
                       f"{len(evidence['observations'])} observations, {len(evidence['features'])} derived features, "
                       f"{len(evidence['uncertainty']['missing'])} missing and {len(evidence['uncertainty']['stale'])} stale.")
            return {"role": role, "provider": self.provider_id, "summary": summary,
                    "execution_mode": "deterministic-fallback", "limits_mutable": False,
                    "prior_episode_count": len(prior), "macro_evidence": evidence}
        elif role == "StructureAnalyst":
            summary = f"Observed {obs.get('structures', 0)} causal structure events on observation run {obs.get('run')}."
        elif role == "PredictionAnalyst":
            m_mae, b_mae = pred.get("model_mae"), pred.get("baseline_mae")
            if m_mae is not None and b_mae is not None:
                delta = round(b_mae - m_mae, 6)
                summary = f"Forecasts={pred.get('forecasts', 0)}, resolved={pred.get('resolved', 0)}; model_mae={m_mae} vs baseline_mae={b_mae} (delta={delta})."
            else:
                summary = f"Forecasts={pred.get('forecasts', 0)}, resolved={pred.get('resolved', 0)}; no MAE comparison available."
            lab = context.get("dev_evidence", {}).get("forecast_lab")
            if lab is not None:
                summary += (
                    f" Synthetic lab matched={lab['matched']}, contradictions={lab['contradictions']}, "
                    f"under_baseline={lab['under_baseline']}, late={lab['late']}, unavailable={lab['unavailable']}, "
                    f"insufficient={lab['insufficient']}, peak_memory_mib={lab['peak_memory_mib']}, "
                    f"estimated_nano_usd={lab['estimated_nano_usd']}, unknown_cost={lab['cost_unknown']}."
                )
        elif role == "RiskReviewer":
            risk_info = rec.get("risk", {})
            summary = (
                f"Rejections={risk_info.get('rejections', 0)}, "
                f"limits_mutable={risk_info.get('limits_mutable', False)}."
            )
        elif role == "ChallengerProposer":
            summary = (
                f"Strategy {context['strategy']} proposed from dev observation {obs.get('run')}; "
                f"prior_rejected={len(prior_rejected)}, prior_unvalidated={len(prior_unval)}."
            )
        elif role == "Evaluator":
            summary = (
                f"Frozen evaluator {rec.get('evaluator')} returned status={context['status']} "
                f"({rec.get('validate', {}).get('reason')})."
            )
        else:  # ReflectionArchivist
            prior_refs = [p["episode_id"][:12] for p in prior[-3:]]
            summary = (
                f"Lesson='{rec.get('reflect', {}).get('lesson')}'; contradiction={rec.get('reflect', {}).get('contradiction')}; "
                f"prior_refs={prior_refs}."
            )

        return {
            "role": role,
            "provider": self.provider_id,
            "execution_mode": "deterministic-fallback",
            "summary": summary,
            "prior_episode_count": len(prior),
            "limits_mutable": False,
        }


def verified_lessons(memory_path: Path) -> list[dict]:
    """Read and verify integrity of all consolidated lessons."""
    resolved = _validate_external_path(memory_path)
    with closing(sqlite3.connect(resolved.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        rows = db.execute(
            "SELECT lesson_key, strategy, regime_tag, lesson, occurrence_count, "
            "first_seen_utc, last_seen_utc, latest_episode_id, digest "
            "FROM lessons ORDER BY strategy, regime_tag"
        ).fetchall()
    out = []
    for l_key, strat, regime, lesson, count, first_utc, last_utc, latest_ep, digest in rows:
        expected = checksum(
            encode([l_key, strat, regime, lesson, count, first_utc, last_utc, latest_ep]).encode()
        )
        if digest != expected:
            raise ValueError(f"lesson integrity mismatch for {l_key}")
        out.append({
            "lesson_key": l_key,
            "strategy": strat,
            "regime_tag": regime,
            "lesson": lesson,
            "occurrence_count": count,
            "first_seen_utc": first_utc,
            "last_seen_utc": last_utc,
            "latest_episode_id": latest_ep,
        })
    return out


def verified_council_runs(memory_path: Path) -> list[dict]:
    """Read and verify integrity of all persisted council runs."""
    resolved = _validate_external_path(memory_path)
    with closing(sqlite3.connect(resolved.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        rows = db.execute(
            "SELECT council_run_id, experiment_id, provider, prior_episode_ids, "
            "opinions_json, created_utc, digest "
            "FROM council_runs ORDER BY created_utc, council_run_id"
        ).fetchall()
    out = []
    for cr_id, exp_id, provider, prior_json, opinions_json, created_utc, digest in rows:
        expected = checksum(
            encode([cr_id, exp_id, provider, prior_json, opinions_json, created_utc]).encode()
        )
        if digest != expected:
            raise ValueError(f"council run integrity mismatch for {cr_id}")
        out.append({
            "council_run_id": cr_id,
            "experiment_id": exp_id,
            "provider": provider,
            "prior_episode_ids": json.loads(prior_json),
            "opinions": json.loads(opinions_json),
            "created_utc": created_utc,
        })
    return out


def validate_council_opinion(opinion: dict) -> dict:
    """Validate structured council opinion and enforce non-mutable risk limits."""
    for key in REQUIRED_OPINION_KEYS:
        if key not in opinion:
            raise ValueError(f"council opinion missing required key: {key}")
    if opinion["limits_mutable"] is not False:
        raise ValueError("council opinion attempted to mutate risk limits")
    return opinion


def summarize_execution_modes(
    opinions: list[dict],
    *,
    cached: bool = False,
) -> tuple[str, dict[str, int], dict[str, str]]:
    """Summarize per-role and aggregate execution modes without relying only on the first opinion."""
    counts = {"external-ai": 0, "deterministic-fallback": 0, "cached": 0}
    role_modes: dict[str, str] = {}
    for op in opinions:
        role = op["role"]
        mode = "cached" if cached else op.get("execution_mode", "deterministic-fallback")
        if mode not in counts:
            counts[mode] = 0
        counts[mode] += 1
        role_modes[role] = mode

    total = len(opinions)
    if cached:
        agg = "cached"
    elif total == 0 or counts["deterministic-fallback"] == total:
        agg = "deterministic-fallback"
    elif counts["external-ai"] == total:
        agg = "external-ai"
    elif counts["external-ai"] > 0:
        agg = "partial-external-ai"
    elif counts.get("mock-ai"):
        agg = "mock-ai" if counts["mock-ai"] == total else "partial-mock-ai"
    else:
        agg = opinions[0].get("execution_mode", "deterministic-fallback")
    return agg, counts, role_modes


def _provider_binding(active_provider) -> str:
    if hasattr(active_provider, "cache_binding"):
        return active_provider.cache_binding
    provider_id = getattr(active_provider, "provider_id", "custom")
    if hasattr(active_provider, "config"):
        cfg_sum = active_provider.config.public_summary()
        auth_sig = checksum(
            encode({
                "config": cfg_sum,
                "capability": "structured_output",
            }).encode()
        )[:12]
        return f"{provider_id}:{cfg_sum['default_model']}:{auth_sig}"
    return provider_id


def run_structured_council(
    memory_path: Path,
    experiment_id: str,
    record: dict,
    *,
    provider=None,
    created_utc: str | None = None,
    synthetic_authorized: bool = False,
    provenance_source: str = "unverified",
    dev_evidence: dict | None = None,
) -> dict:
    """Retrieve prior memory (excluding self & holdout P&L), run 7-role council, persist & verify."""
    resolved = init_memory_db(memory_path)
    active_provider = provider or OfflineRuleCouncilProvider()
    provider_binding = _provider_binding(active_provider)
    if dev_evidence and "forecast_lab" in dev_evidence:
        provider_binding += ":lab:" + checksum(encode(dev_evidence["forecast_lab"]).encode())
    if dev_evidence and "macro" in dev_evidence:
        provider_binding += ":macro:" + checksum(encode(dev_evidence["macro"]).encode())

    existing_runs = [
        r for r in verified_council_runs(resolved)
        if r["experiment_id"] == experiment_id and r["provider"] == provider_binding
    ]
    if existing_runs:
        prev = existing_runs[0]
        ingested = ingest_experiment(resolved, experiment_id, record, created_utc=created_utc)
        agg_mode, mode_counts, role_modes = summarize_execution_modes(prev["opinions"], cached=True)
        return {
            "council_run_id": prev["council_run_id"],
            "experiment_id": experiment_id,
            "provider": prev["provider"],
            "execution_mode": agg_mode,
            "execution_mode_counts": mode_counts,
            "role_execution_modes": role_modes,
            "prior_episode_ids": prev["prior_episode_ids"],
            "roles_executed": len(prev["opinions"]),
            "opinions": prev["opinions"],
            "episode": ingested,
        }

    strategy = record["propose"]["strategy_candidate"]
    prior = [
        {
            "episode_id": ep["episode_id"],
            "experiment_id": ep["experiment_id"],
            "strategy": ep["strategy"],
            "status": ep["status"],
            "regime_tag": ep["regime_tag"],
            "lesson": ep["lesson"],
            "contradiction": ep["contradiction"],
        }
        for ep in verified_episodes(resolved)
        if ep["strategy"] == strategy and ep["experiment_id"] != experiment_id
    ]

    # Strip holdout evaluation metrics before passing context to any council provider
    sanitized_record = {k: v for k, v in record.items() if k != "evaluate"}
    roles = (
        "MacroAnalyst",
        "StructureAnalyst",
        "PredictionAnalyst",
        "RiskReviewer",
        "ChallengerProposer",
        "Evaluator",
        "ReflectionArchivist",
    )
    ctx = {
        "experiment_id": experiment_id,
        "strategy": strategy,
        "status": record["propose"]["status"],
        "dataset": record["record"]["dataset"],
        "synthetic_authorized": synthetic_authorized,
        "provenance_source": provenance_source,
        "record": sanitized_record,
        "dev_evidence": dev_evidence or {},
        "prior_episodes": prior,
    }
    opinions = [validate_council_opinion(active_provider.synthesize(role, ctx)) for role in roles]
    ingested = ingest_experiment(resolved, experiment_id, record, created_utc=created_utc)

    prior_ids = [p["episode_id"] for p in prior]
    opinions_json = encode(opinions)
    prior_json = encode(prior_ids)
    exec_mode, mode_counts, role_modes = summarize_execution_modes(opinions, cached=False)
    council_run_id = checksum(f"{experiment_id}:{provider_binding}:{opinions_json}".encode())
    timestamp = created_utc or _utc_now_iso()
    cr_digest = checksum(
        encode([council_run_id, experiment_id, provider_binding, prior_json, opinions_json, timestamp]).encode()
    )

    with closing(sqlite3.connect(resolved)) as db, db:
        db.execute(
            """INSERT OR REPLACE INTO council_runs (
                council_run_id, experiment_id, provider, prior_episode_ids,
                opinions_json, created_utc, digest
            ) VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (council_run_id, experiment_id, provider_binding, prior_json, opinions_json, timestamp, cr_digest),
        )

    return {
        "council_run_id": council_run_id,
        "experiment_id": experiment_id,
        "provider": provider_binding,
        "execution_mode": exec_mode,
        "execution_mode_counts": mode_counts,
        "role_execution_modes": role_modes,
        "prior_episode_ids": prior_ids,
        "roles_executed": len(opinions),
        "opinions": opinions,
        "episode": ingested,
    }


def run_learning_cycles(
    memory_path: Path,
    experiments: list[tuple[str, dict]],
    *,
    provider=None,
) -> list[dict]:
    """Run multiple sequential continuous learning cycles where each cycle sees prior memory."""
    return [
        run_structured_council(memory_path, exp_id, rec, provider=provider)
        for exp_id, rec in experiments
    ]


def export_learning_summary(memory_path: Path) -> str:
    """Export deterministic Markdown summary from cryptographically verified episodes and lessons."""
    episodes = verified_episodes(memory_path)
    lessons = verified_lessons(memory_path)

    lines = [
        "# AzworxQuant V6.1 — Continuous Learning Memory Summary",
        "",
        f"Schema: `{LEARNING_SCHEMA_VERSION}`",
        "",
        "## Episodes",
        "",
        "| Episode ID | Strategy | Status | Regime | Net P&L (USD) | Drawdown (USD) |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    for ep in episodes:
        lines.append(
            f"| `{ep['episode_id']}` | {ep['strategy']} | {ep['status']} | {ep['regime_tag']} | "
            f"{ep['net_pnl_usd']} | {ep['drawdown_usd']} |"
        )

    lines.extend(["", "## Consolidated Lessons", ""])
    for l in lessons:
        lines.append(
            f"- **{l['strategy']}** (`{l['regime_tag']}`, count={l['occurrence_count']}, evidence=`{l['latest_episode_id']}`): {l['lesson']}"
        )
    lines.append("")
    return "\n".join(lines)


def export_obsidian_vault(memory_path: Path, vault_dir: Path) -> dict:
    """Export an Obsidian-compatible Markdown vault with verified lessons, experiments, failures, and decisions."""
    episodes = verified_episodes(memory_path)
    lessons = verified_lessons(memory_path)
    council_rows = verified_council_runs(memory_path)
    resolved_vault = _validate_external_path(vault_dir)
    for sub in ("episodes", "lessons", "decisions"):
        (resolved_vault / sub).mkdir(parents=True, exist_ok=True)

    index_lines = [
        "---",
        f"schema: {LEARNING_SCHEMA_VERSION}",
        "tags: [azworxquant, v6-1, continuous-learning]",
        "---",
        "",
        "# AzworxQuant V6.1 — Learning Vault",
        "",
        "- [[museum_of_failures|Museum of Failures]]",
        "",
        "## Episodes",
        "",
    ]
    failure_lines = [
        "---",
        "tags: [azworxquant, museum-of-failures]",
        "---",
        "",
        "# Museum of Failures",
        "",
    ]
    for ep in episodes:
        ep_id = ep["episode_id"]
        index_lines.append(f"- [[episodes/{ep_id}|{ep['strategy']} ({ep['status']}) — {ep['regime_tag']}]]")
        if ep["status"] in ("rejected", "unvalidated"):
            failure_lines.append(
                f"- [[episodes/{ep_id}|{ep_id[:12]}]] — **{ep['strategy']}** `{ep['status']}` "
                f"(`{ep['regime_tag']}`), rollback: `{ep['rollback_reference']}`"
            )
        ep_content = [
            "---",
            f"episode_id: {ep_id}",
            f"experiment_id: {ep['experiment_id']}",
            f"strategy: {ep['strategy']}",
            f"status: {ep['status']}",
            f"regime: {ep['regime_tag']}",
            f"dataset_sha256: {ep['dataset_sha256']}",
            f"rollback_reference: {ep['rollback_reference']}",
            "---",
            "",
            f"# Episode {ep_id}",
            "",
            f"- **Lesson:** {ep['lesson']}",
            f"- **Contradiction:** {ep['contradiction'] or 'None'}",
            f"- **Index:** [[00_Index]]",
            "",
        ]
        (resolved_vault / "episodes" / f"{ep_id}.md").write_text("\n".join(ep_content), encoding="utf-8")

    index_lines.extend(["", "## Lessons", ""])
    for l in lessons:
        l_key, strat, regime, count, lesson, latest_ep = (
            l["lesson_key"], l["strategy"], l["regime_tag"], l["occurrence_count"], l["lesson"], l["latest_episode_id"]
        )
        index_lines.append(f"- [[lessons/{l_key}|{strat} — {regime} (count={count})]]")
        l_content = [
            "---",
            f"lesson_key: {l_key}",
            f"strategy: {strat}",
            f"regime: {regime}",
            f"occurrence_count: {count}",
            f"latest_episode_id: {latest_ep}",
            "---",
            "",
            f"# Lesson {l_key[:12]}",
            "",
            lesson,
            "",
            f"Latest evidence: [[episodes/{latest_ep}]]",
            "",
        ]
        (resolved_vault / "lessons" / f"{l_key}.md").write_text("\n".join(l_content), encoding="utf-8")

    index_lines.extend(["", "## Decision Records", ""])
    for cr in council_rows:
        cr_id, exp_id, provider, prior_ids = (
            cr["council_run_id"], cr["experiment_id"], cr["provider"], cr["prior_episode_ids"]
        )
        index_lines.append(f"- [[decisions/{cr_id}|Council {cr_id[:12]} ({provider})]]")
        d_content = [
            "---",
            f"council_run_id: {cr_id}",
            f"experiment_id: {exp_id}",
            f"provider: {provider}",
            f"approval: human-only",
            "---",
            "",
            f"# Council Decision {cr_id}",
            "",
            f"Prior episodes referenced: `{encode(prior_ids)}`",
            "",
        ]
        (resolved_vault / "decisions" / f"{cr_id}.md").write_text("\n".join(d_content), encoding="utf-8")

    (resolved_vault / "museum_of_failures.md").write_text("\n".join(failure_lines) + "\n", encoding="utf-8")
    (resolved_vault / "00_Index.md").write_text("\n".join(index_lines) + "\n", encoding="utf-8")
    return {
        "vault_dir": str(resolved_vault),
        "episodes_exported": len(episodes),
        "lessons_exported": len(lessons),
        "decisions_exported": len(council_rows),
    }


def measure_learning_performance(
    memory_path: Path,
    experiments: list[tuple[str, dict]],
    *,
    require_psutil: bool = False,
) -> dict:
    """Measure latency and memory footprint for continuous learning cycles."""
    psutil_mod = None
    try:
        import psutil as psutil_mod  # type: ignore
    except ImportError:
        if require_psutil:
            raise

    tracemalloc.start()
    rss_before_mb = psutil_mod.Process(os.getpid()).memory_info().rss / (1024 * 1024) if psutil_mod else None
    t0 = time.perf_counter()
    results = run_learning_cycles(memory_path, experiments)
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    _, peak_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    rss_after_mb = psutil_mod.Process(os.getpid()).memory_info().rss / (1024 * 1024) if psutil_mod else None

    return {
        "cycles": len(results),
        "elapsed_ms": round(elapsed_ms, 3),
        "tracemalloc_peak_kb": round(peak_bytes / 1024.0, 2),
        "rss_before_mb": round(rss_before_mb, 2) if rss_before_mb is not None else None,
        "rss_after_mb": round(rss_after_mb, 2) if rss_after_mb is not None else None,
    }


def run_async_research_council(
    memory_path: Path,
    experiment_id: str,
    record: dict,
    *,
    provider=None,
    created_utc: str | None = None,
    synthetic_authorized: bool = False,
    provenance_source: str = "unverified",
    dev_evidence: dict | None = None,
    max_workers: int = 1,
) -> dict:
    """Execute the 7-role council in a bounded worker pool with per-role timing and memory telemetry.

    Advisory only; never blocks deterministic execution or mutates risk limits.
    """
    resolved = init_memory_db(memory_path)
    active_provider = provider or OfflineRuleCouncilProvider()
    provider_binding = _provider_binding(active_provider)
    if dev_evidence and "forecast_lab" in dev_evidence:
        provider_binding += ":lab:" + checksum(encode(dev_evidence["forecast_lab"]).encode())
    if dev_evidence and "macro" in dev_evidence:
        provider_binding += ":macro:" + checksum(encode(dev_evidence["macro"]).encode())

    existing_runs = [
        r for r in verified_council_runs(resolved)
        if r["experiment_id"] == experiment_id and r["provider"] == provider_binding
    ]
    if existing_runs:
        prev = existing_runs[0]
        ingested = ingest_experiment(resolved, experiment_id, record, created_utc=created_utc)
        agg_mode, mode_counts, role_modes = summarize_execution_modes(prev["opinions"], cached=True)
        return {
            "council_run_id": prev["council_run_id"],
            "experiment_id": experiment_id,
            "provider": prev["provider"],
            "execution_mode": agg_mode,
            "execution_mode_counts": mode_counts,
            "role_execution_modes": role_modes,
            "prior_episode_ids": prev["prior_episode_ids"],
            "roles_executed": len(prev["opinions"]),
            "opinions": prev["opinions"],
            "telemetry": {
                "total_duration_ms": 0.0,
                "per_role_latency_ms": {},
                "tracemalloc_peak_kb": 0.0,
                "cached": True,
                "max_workers": max(1, min(max_workers, 7)),
            },
            "episode": ingested,
        }

    strategy = record["propose"]["strategy_candidate"]
    prior = [
        {
            "episode_id": ep["episode_id"],
            "experiment_id": ep["experiment_id"],
            "strategy": ep["strategy"],
            "status": ep["status"],
            "regime_tag": ep["regime_tag"],
            "lesson": ep["lesson"],
            "contradiction": ep["contradiction"],
        }
        for ep in verified_episodes(resolved)
        if ep["strategy"] == strategy and ep["experiment_id"] != experiment_id
    ]
    sanitized_record = {k: v for k, v in record.items() if k != "evaluate"}
    roles = (
        "MacroAnalyst",
        "StructureAnalyst",
        "PredictionAnalyst",
        "RiskReviewer",
        "ChallengerProposer",
        "Evaluator",
        "ReflectionArchivist",
    )
    ctx = {
        "experiment_id": experiment_id,
        "strategy": strategy,
        "status": record["propose"]["status"],
        "dataset": record["record"]["dataset"],
        "synthetic_authorized": synthetic_authorized,
        "provenance_source": provenance_source,
        "record": sanitized_record,
        "dev_evidence": dev_evidence or {},
        "prior_episodes": prior,
    }

    was_tracing = tracemalloc.is_tracing()
    if not was_tracing:
        tracemalloc.start()
    t_total_0 = time.perf_counter()
    per_role_ms: dict[str, float] = {}

    def _run_role(role_name: str) -> dict:
        t0 = time.perf_counter()
        op = validate_council_opinion(active_provider.synthesize(role_name, ctx))
        per_role_ms[role_name] = round((time.perf_counter() - t0) * 1000.0, 3)
        return op

    bounded_workers = max(1, min(max_workers, 7))
    with ThreadPoolExecutor(max_workers=bounded_workers) as pool:
        opinions = list(pool.map(_run_role, roles))

    total_ms = round((time.perf_counter() - t_total_0) * 1000.0, 3)
    _, peak_bytes = tracemalloc.get_traced_memory()
    if not was_tracing:
        tracemalloc.stop()

    ingested = ingest_experiment(resolved, experiment_id, record, created_utc=created_utc)
    prior_ids = [p["episode_id"] for p in prior]
    opinions_json = encode(opinions)
    prior_json = encode(prior_ids)
    exec_mode, mode_counts, role_modes = summarize_execution_modes(opinions, cached=False)
    council_run_id = checksum(f"{experiment_id}:{provider_binding}:{opinions_json}".encode())
    timestamp = created_utc or _utc_now_iso()
    cr_digest = checksum(
        encode([council_run_id, experiment_id, provider_binding, prior_json, opinions_json, timestamp]).encode()
    )
    with closing(sqlite3.connect(resolved)) as db, db:
        db.execute(
            """INSERT OR REPLACE INTO council_runs (
                council_run_id, experiment_id, provider, prior_episode_ids,
                opinions_json, created_utc, digest
            ) VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (council_run_id, experiment_id, provider_binding, prior_json, opinions_json, timestamp, cr_digest),
        )

    return {
        "council_run_id": council_run_id,
        "experiment_id": experiment_id,
        "provider": provider_binding,
        "execution_mode": exec_mode,
        "execution_mode_counts": mode_counts,
        "role_execution_modes": role_modes,
        "prior_episode_ids": prior_ids,
        "roles_executed": len(opinions),
        "opinions": opinions,
        "telemetry": {
            "total_duration_ms": total_ms,
            "per_role_latency_ms": per_role_ms,
            "tracemalloc_peak_kb": round(peak_bytes / 1024.0, 2),
            "cached": False,
            "max_workers": bounded_workers,
        },
        "episode": ingested,
    }
