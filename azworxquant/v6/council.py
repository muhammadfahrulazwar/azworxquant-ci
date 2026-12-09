"""Deterministic offline research council with an append-only experiment registry."""
import argparse
from contextlib import closing
import json
from pathlib import Path
import sqlite3
from statistics import mean

from azworxquant.market_data.core import checksum, publish
from azworxquant.v6.ledger import encode, read_completed
from azworxquant.v6.prediction import verified_predictions
from azworxquant.v6.tick_import import REPO

EVALUATOR = "holdout-net-pnl-and-drawdown-v2"


def read_run(path, id_):
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        return read_completed(db, id_)


def predictions(path, run_id):
    if path is None:
        return {"resolved": 0}
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        rows = list(verified_predictions(db, run_id))
    outcomes = [outcome for _, _, outcome in rows if outcome is not None]
    return {"forecasts":len(rows), "resolved":len(outcomes),
            "model_mae":mean(o["absolute_error"] for o in outcomes) if outcomes else None,
            "baseline_mae":mean(o["baseline_error"] for o in outcomes) if outcomes else None}


def evaluate(champion, challenger):
    """Frozen evaluator. A pass only permits a human research review."""
    from decimal import Decimal

    left, right = champion["metrics"], challenger["metrics"]
    if champion["replay"]["synthetic"] or challenger["replay"]["synthetic"]:
        return "unvalidated", "synthetic evidence"
    def sessions(run):
        return {row["utc"][:10] for row in run.get("equity", [])}

    if (len(sessions(champion) & sessions(challenger)) < 20 or right["closed_trades"] < 30
            or (champion["replay"].get("strategy") != "S0" and left["closed_trades"] < 30)):
        return "unvalidated", "requires 20 matched UTC dates and 30 closed trades per active strategy"
    if (Decimal(right["net_pnl_usd"]) <= Decimal(left["net_pnl_usd"])
            or Decimal(right["drawdown_usd"]) > Decimal(left["drawdown_usd"])):
        return "rejected", "challenger failed frozen P&L and drawdown criteria"
    return "review-only", "criteria met; human approval required"


def cycle(ledger, registry, champion_id, challenger_id, *, journal=None, observation_id=None):
    if registry.resolve().is_relative_to(REPO) or registry.resolve() in {
        ledger.resolve(), journal.resolve() if journal else None,
    }:
        raise ValueError("registry must be separate and outside the repository")
    a, champion = read_run(ledger, champion_id)
    b, challenger = read_run(ledger, challenger_id)
    if (a.get("partition") != "holdout" or a.get("scenario") != "baseline"
            or b.get("strategy") == a.get("strategy")
            or {k:v for k,v in a.items() if k != "strategy"} != {k:v for k,v in b.items() if k != "strategy"}):
        raise ValueError("matched baseline holdout runs with distinct strategies required")
    observation = challenger
    if observation_id:
        source, observation = read_run(ledger, observation_id)
        if source.get("partition") != "development" or any(
            source.get(key) != b.get(key) for key in ("dataset", "split", "strategy", "engine", "code_sha256", "configuration")
        ):
            raise ValueError("observation must match the challenger development partition")
    forecast_metrics = predictions(journal, observation_id or challenger_id)
    status, reason = evaluate(champion, challenger)
    record = {
        "workflow": "deterministic", "evaluator": EVALUATOR,
        "observe": {"run": observation_id or challenger_id, "structures": len(observation["structure"]),
                    "prediction": forecast_metrics},
        "record": {"champion": champion_id, "challenger": challenger_id, "dataset": b["dataset"]["sha256"]},
        "evaluate": {"champion": champion["metrics"], "challenger": challenger["metrics"]},
        "reflect": {"lesson": "Require authorized unseen data and matched baselines.",
                    "contradiction": ("Lower forecast error does not authorize strategy promotion."
                                      if forecast_metrics["resolved"] else None)},
        "propose": {"strategy_candidate": b["strategy"], "status": status},
        "validate": {"reason": reason, "approval": "human-only", "active_strategy_changed": False,
                     "rollback_reference": champion_id},
        "risk": {"rejections": challenger["metrics"]["rejections"], "limits_mutable": False},
    }
    return register_experiment(registry, record), record


def register_experiment(registry, record):
    """Publish one canonical experiment and its candidate metadata atomically."""
    payload = encode(record)
    key = checksum(payload.encode())
    metadata = (record["propose"]["strategy_candidate"], record["propose"]["status"],
                record["validate"]["rollback_reference"])
    with closing(sqlite3.connect(registry)) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS experiments(id TEXT PRIMARY KEY, evidence TEXT NOT NULL)")
        db.execute("""CREATE TABLE IF NOT EXISTS candidates(id TEXT PRIMARY KEY, strategy TEXT NOT NULL,
                   status TEXT NOT NULL, rollback_reference TEXT NOT NULL)""")
        db.execute("INSERT OR IGNORE INTO experiments VALUES (?,?)", (key, payload))
        db.execute("INSERT OR IGNORE INTO candidates VALUES (?,?,?,?)", (key, *metadata))
        if db.execute("SELECT strategy,status,rollback_reference FROM candidates WHERE id=?",
                      (key,)).fetchone() != metadata:
            raise ValueError("candidate registry integrity mismatch")
        if db.execute("SELECT evidence FROM experiments WHERE id=?", (key,)).fetchone() != (payload,):
            raise ValueError("experiment integrity mismatch")
    return key


def verified_experiments(db):
    rows = db.execute("""SELECT e.id,e.evidence,c.strategy,c.status,c.rollback_reference
        FROM experiments e LEFT JOIN candidates c ON e.id=c.id ORDER BY e.id""")
    for key, payload, strategy, status, rollback in rows:
        if checksum(payload.encode()) != key:
            raise ValueError("experiment integrity mismatch")
        record = json.loads(payload)
        if (strategy, status, rollback) != (
            record["propose"]["strategy_candidate"], record["propose"]["status"],
            record["validate"]["rollback_reference"],
        ):
            raise ValueError("candidate registry integrity mismatch")
        yield {"id": key, **record}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("ledger", "registry"):
        parser.add_argument(name, type=Path)
    parser.add_argument("champion")
    parser.add_argument("challenger")
    parser.add_argument("markdown", type=Path)
    parser.add_argument("--journal", type=Path)
    parser.add_argument("--observation")
    args = parser.parse_args()
    key, record = cycle(args.ledger,args.registry,args.champion,args.challenger,
                        journal=args.journal,observation_id=args.observation)
    sections = {"Market Structure Analyst":"observe","Quantitative Researcher":"record",
                "Prediction Analyst":"observe","Strategy Critic":"reflect","Risk Reviewer":"risk",
                "Performance Evaluator":"evaluate","Research Coordinator":"validate"}
    text = [f"# Experiment {key}", "", "Deterministic research council", ""]
    for title, section in sections.items():
        text += [f"## {title}", "", "```json", json.dumps(record[section], indent=2), "```", ""]
    text += ["## Museum of Failures", "", record["validate"]["reason"], "",
             "## Strategy candidate", "", record["propose"]["status"], ""]
    publish(args.markdown,"\n".join(text).encode())
    print(key)


if __name__ == "__main__":
    main()
