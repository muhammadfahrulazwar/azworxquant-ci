"""Development-only Council evidence and untrusted structured proposal validation."""
from contextlib import closing
import json
import sqlite3

from azworxquant.v6.knowledge_graph import build_knowledge_graph
from azworxquant.v6.learning import museum_of_failures, run_structured_council, verified_council_runs
from azworxquant.v6.strategy_lab import configuration, digest, read_experiment

TEXT_FIELDS = ("hypothesis", "expected_failure_modes", "criteria", "uncertainty")
PROPOSAL_KEYS = {"strategy", "required_evidence", "configuration", *TEXT_FIELDS}


def development_rows(batch):
    return [r for r in batch["evidence"]["rows"] if r["spec"]["partition"] == "development"]


def validate_proposal(raw, batch):
    if not isinstance(raw, dict) or raw.keys() != PROPOSAL_KEYS or raw["strategy"] != "S3":
        raise ValueError("unapproved strategy proposal schema")
    if any(not isinstance(raw[field], str) or not 1 <= len(raw[field].strip()) <= 240
           for field in TEXT_FIELDS):
        raise ValueError("invalid proposal narrative")
    evidence = raw["required_evidence"]
    eligible = {row["id"] for row in development_rows(batch)}
    if (not isinstance(evidence, list) or not 1 <= len(evidence) <= 12
            or any(not isinstance(key, str) or key not in eligible for key in evidence)
            or len(set(evidence)) != len(evidence)):
        raise ValueError("proposal evidence must be verified development runs")
    # Only numeric/enumerated configuration is eligible for subsequent operator submission.
    config = configuration(raw["configuration"])
    original = configuration(batch["evidence"]["manifest"]["configuration"])
    if (not set(config.lookbacks) <= set(original.lookbacks)
            or not set(config.dip_cents) <= set(original.dip_cents)
            or not set(config.features) <= set(original.features)
            or config.max_runs > original.max_runs or config.wall_seconds > original.wall_seconds
            or config.memory_mib > original.memory_mib):
        raise ValueError("proposal exceeds approved development scope")
    return config


def review_context(batch):
    rows = development_rows(batch)
    losses = sum(r["outcome"]["metrics"]["net_pnl_usd"].startswith("-") for r in rows)
    inactivity = sum(not r["outcome"]["metrics"]["entries"] for r in rows)
    denials = sum(sum(r["outcome"]["metrics"]["risk_denials"].values()) for r in rows)
    proposal = {
        "strategy": "S3", "required_evidence": [r["id"] for r in rows],
        "hypothesis": "A closed-bar dip may revert within a bounded holding period.",
        "configuration": batch["evidence"]["manifest"]["configuration"],
        "expected_failure_modes": "Persistent price drift, spread expansion, capped entries, and late quotes.",
        "criteria": "Compare against cash and EMA with matched scenarios, costs, and earlier-only selection.",
        "uncertainty": "Synthetic sessions exercise mechanics. Real-market behavior is unknown.",
    }
    validate_proposal(proposal, batch)
    record = {
        "workflow": "strategy-lab-development", "evaluator": "forward-session-selection-v1",
        "observe": {"run": rows[0]["id"], "structures": 0, "prediction": {}},
        "record": {"dataset": digest([r["spec"]["session_sha256"] for r in rows])},
        "evaluate": {"challenger": {"net_pnl_usd": rows[0]["outcome"]["metrics"]["net_pnl_usd"],
                                    "drawdown_usd": rows[0]["outcome"]["metrics"]["drawdown_usd"]}},
        "reflect": {"lesson": "Track cost, time exits, and inactivity before independent economic validation.",
                    "contradiction": "Synthetic validation never authorizes promotion."},
        "propose": {"strategy_candidate": "S3", "status": "unvalidated", "structured": proposal},
        "validate": {"reason": "Synthetic only; economic acceptance unavailable.", "approval": "human-only",
                     "active_strategy_changed": False, "rollback_reference": rows[0]["id"]},
        "risk": {"rejections": denials, "limits_mutable": False},
    }
    summary = {"run_ids": proposal["required_evidence"], "losses": losses, "inactive": inactivity,
               "denials": denials, "failure_class": "synthetic-or-insufficient-evidence"}
    return record, summary


def critique(database, memory, batch_id):
    with closing(sqlite3.connect(database)) as db:
        batch = read_experiment(db, batch_id)
    record, summary = review_context(batch)
    return run_structured_council(memory, digest(record), record,
                                  dev_evidence={"strategy_lab": summary})


def verified_review(batch, memory):
    record, summary = review_context(batch)
    exp_id = digest(record)
    runs = [run for run in verified_council_runs(memory) if run["experiment_id"] == exp_id]
    failures = [ep for ep in museum_of_failures(memory, strategy="S3") if ep["experiment_id"] == exp_id]
    if (len(runs) != 1 or len(failures) != 1 or len(runs[0]["opinions"]) != 7
            or any(op["execution_mode"] != "deterministic-fallback" for op in runs[0]["opinions"])):
        raise ValueError("strategy review integrity failure")
    episode = failures[0]
    graph = build_knowledge_graph(memory)
    node = f"episode:{episode['episode_id']}"
    return {"opinions": runs[0]["opinions"], "council_run_id": runs[0]["council_run_id"],
            "proposal": record["propose"]["structured"], "development": summary,
            "failure": episode, "graph_links": len(graph.successors(node))}


def mock_proposal(transport, batch):
    """Test a mock producer only. No automatic execution or live Gateway extension."""
    record, _ = review_context(batch)
    raw = transport(json.dumps(record["propose"]["structured"]))
    if not isinstance(raw, str) or len(raw.encode()) > 8192:
        raise ValueError("unbounded mock proposal")
    return validate_proposal(json.loads(raw), batch)
