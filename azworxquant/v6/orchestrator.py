"""Operator-started synthetic research with sealed, replayable SQLite checkpoints."""
from contextlib import closing, contextmanager
from dataclasses import asdict, dataclass
from decimal import Decimal
from hashlib import sha256
from itertools import product
import json
import sqlite3
from time import monotonic

from azworxquant.v6 import research_evidence as aligned, strategy_lab as lab
from azworxquant.v6.ai_gateway import ROLES, integer
from azworxquant.v6.candles import CandleAggregator
from azworxquant.v6.council import register_experiment
from azworxquant.v6.ledger import encode
from azworxquant.v6.learning import ingest_experiment, museum_of_failures, verified_episodes
from azworxquant.v6.knowledge_graph import build_knowledge_graph
from azworxquant.v6.proposal_contract import (
    CONTRACT_VERSION, ProposalViolation, candidate_grid, evidence_ids, validate_selection,
)
from azworxquant.v6.strategy_features import DIPS, LOOKBACKS, FeatureStream
from azworxquant.v6.structure import MarketStructure
from azworxquant.v6.terminal_jobs import now, open_readonly, safe_file

BOOT = ("initialization", "provenance", "observations", "features", "macro", "forecast")
CYCLE = ("council", "proposal", "validation", "experiment", "evaluation", "critique", "reflection", "next-cycle")
SOURCES = ("market", "structure", "macro", "forecast", "chronos", "memory")
ALL_STAGES = (*BOOT, *CYCLE, "terminal")


@dataclass(frozen=True)
class SessionConfig:
    objective: str = "Compare causal S3 parameters with matched synthetic baselines"
    dataset: str = "strategy-lab-v1"
    policy: str = "synthetic-research-v1"
    lookbacks: tuple = LOOKBACKS
    dip_cents: tuple = (20,)
    enabled_evidence: tuple = ("market", "structure", "macro", "forecast", "memory")
    required_evidence: tuple = ("market", "structure")
    mode: str = "deterministic"
    routes: tuple = ("mock-a", "mock-b", "mock-a", "mock-b", "mock-a", "mock-b", "mock-a")
    fallback_roles: tuple = ()
    provider_request_budget: int = 63
    max_cycles: int = 3
    experiment_budget: int = 3
    request_budget: int = 21
    token_budget: int = 16384
    cost_budget: int = 0
    wall_seconds: int = 25
    memory_mib: int = 256
    concurrency: int = 1
    memory_sessions: tuple = ()
    external_authorized: bool = False
    paid_authorized: bool = False


def configuration(raw):
    cfg = SessionConfig(**raw)
    if (cfg.dataset not in ("strategy-lab-v1", aligned.DATASET) or cfg.policy != "synthetic-research-v1"
            or cfg.mode not in ("deterministic", "mock", "configured-mock", "configured-external")
            or not isinstance(cfg.objective, str) or not 1 <= len(cfg.objective.strip()) <= 160
            or not cfg.objective.isprintable()):
        raise ValueError("invalid research session scope")
    if type(cfg.external_authorized) is not bool or type(cfg.paid_authorized) is not bool:
        raise ValueError("invalid authorization flag")
    if cfg.mode == "configured-external" and not cfg.external_authorized:
        raise ValueError("external AI mode requires explicit authorization")
    if cfg.paid_authorized and cfg.mode != "configured-external":
        raise ValueError("paid authorization requires configured-external mode")
    cost_high = 10**11 if (cfg.mode == "configured-external" and cfg.paid_authorized) else 0
    wall_high = 120 if cfg.mode == "configured-external" else 30
    for name, low, high in (
        ("max_cycles", 1, 9), ("experiment_budget", 0, 9), ("request_budget", 0, 63),
        ("provider_request_budget", 0, 63), ("token_budget", 0, 100000), ("cost_budget", 0, cost_high), ("wall_seconds", 1, wall_high),
        ("memory_mib", 128, 512), ("concurrency", 1, 1),
    ):
        integer(getattr(cfg, name), low, high)
    values = asdict(cfg)
    for name, allowed in (("lookbacks", LOOKBACKS), ("dip_cents", DIPS), ("required_evidence", SOURCES),
                          ("enabled_evidence", SOURCES)):
        items = values[name]
        if (not isinstance(items, (list, tuple)) or not items
                or any(type(item) is not type(allowed[0]) or item not in allowed for item in items)
                or len(items) != len(set(items))):
            raise ValueError("invalid research allowlist")
        values[name] = tuple(sorted(items))
    if (not isinstance(cfg.routes, (list, tuple)) or len(cfg.routes) != len(ROLES)
            or any(route not in ("mock-a", "mock-b") for route in cfg.routes)):
        raise ValueError("invalid role routing")
    enabled = set(cfg.enabled_evidence)
    if not set(cfg.required_evidence) <= enabled or not {"market", "structure"} <= enabled:
        raise ValueError("required evidence must be enabled alongside market and structure")
    if (not isinstance(cfg.fallback_roles, (list, tuple))
            or any(role not in ROLES for role in cfg.fallback_roles)
            or len(set(cfg.fallback_roles)) != len(cfg.fallback_roles)):
        raise ValueError("invalid fallback routing")
    values["fallback_roles"] = tuple(role for role in ROLES if role in cfg.fallback_roles)
    values["routes"] = tuple(cfg.routes)
    from azworxquant.v6.research_intelligence import SESSION_ID

    if (not isinstance(cfg.memory_sessions, (tuple, list)) or len(cfg.memory_sessions) > 8
            or any(not isinstance(sid, str) or not SESSION_ID.fullmatch(sid) for sid in cfg.memory_sessions)
            or len(cfg.memory_sessions) != len(set(cfg.memory_sessions))):
        raise ValueError("invalid source session list")
    values["memory_sessions"] = tuple(cfg.memory_sessions)
    if cfg.dataset != aligned.DATASET and (cfg.memory_sessions or cfg.mode in ("configured-mock", "configured-external")
                                          or "chronos" in enabled):
        raise ValueError("aligned evidence requires the aligned dataset")
    if cfg.memory_sessions and "memory" not in enabled:
        raise ValueError("source sessions require memory evidence")
    if "chronos" in enabled and "forecast" not in enabled:
        raise ValueError("Chronos requires the forecast evidence source")
    return SessionConfig(**values)


def checkpoint_config(cfg):
    configuration = asdict(cfg)
    if cfg.dataset != aligned.DATASET:
        configuration.pop("memory_sessions")
    return configuration


class Stop(ValueError):
    pass


def position(records):
    if not records:
        return 0, BOOT[0]
    last = records[-1]
    cycle, stage = last["cycle"], last["stage"]
    if stage == "terminal":
        return None
    if last["status"] in ("failed", "unavailable"):
        return cycle, "terminal"
    if stage in BOOT:
        index = BOOT.index(stage) + 1
        return (0, BOOT[index]) if index < len(BOOT) else (1, CYCLE[0])
    if stage == CYCLE[-1]:
        return (cycle, "terminal") if last["output"]["stop"] else (cycle + 1, CYCLE[0])
    return cycle, CYCLE[CYCLE.index(stage) + 1]


def read_trace(db, session, config):
    previous = lab.digest([session, checkpoint_config(config)])
    records = []
    for body, seal in db.execute("SELECT payload, seal FROM checkpoints ORDER BY sequence"):
        record = json.loads(body)
        if (seal != lab.digest(record) or record["input_sha256"] != previous
                or record["output_sha256"] != lab.digest(record["output"])
                or record["status"] not in ("completed", "failed", "unavailable")
                or (record["status"] == "completed") != (record["error"] is None)
                or (record["cycle"], record["stage"]) != position(records)):
            raise ValueError("checkpoint integrity failed")
        records.append({**record, "id": seal})
        previous = seal
    return records


def append(db, records, session, config, stage, cycle, output, *, started, seconds,
           status="completed", mode="deterministic", error=None):
    if (cycle, stage) != position(records):
        raise ValueError("invalid stage transition")
    record = {"stage": stage, "cycle": cycle, "started": started, "ended": now(),
              "seconds": seconds, "status": status, "mode": mode, "error": error,
              "input_sha256": records[-1]["id"] if records else lab.digest([session, checkpoint_config(config)]),
              "output_sha256": lab.digest(output), "output": output, "peak_rss_bytes": lab.peak_memory()}
    seal = lab.digest(record)
    db.execute("INSERT INTO checkpoints(payload,seal) VALUES (?,?)", (encode(record), seal))
    db.execute("DELETE FROM pending")
    db.commit()
    records.append({**record, "id": seal})


def prepare_market(session):
    aggregator, structure, features = CandleAggregator(), MarketStructure(1), FeatureStream(3)
    bars, events, last = [], [], None
    for quote in session.ticks:
        for bar in aggregator.add(quote):
            if bar.minutes == 1:
                bars.append(bar)
                events.extend(asdict(event) for event in structure.add(bar))
                last = features.add(bar, quote)
    return {"source": session.descriptor(), "partition": "development",
            "available_at": session.end.isoformat(), "bars": len(bars),
            "closes": [str(b.close) for b in bars[-2:]], "structure": events, "latest_features": last,
            "observations": [{"start": b.start.isoformat(), "available_at": b.available_at.isoformat(),
                              "close": str(b.close)} for b in bars]}


def proposal_template(config, refs, cycle):
    grid = list(product(config.lookbacks, config.dip_cents))
    if cycle > len(grid):
        raise Stop("no_eligible_new_hypothesis")
    lookback, dip = grid[cycle - 1]
    return {
        "question": "Does the candidate exceed cash and EMA after execution costs?",
        "hypothesis": "A causal closed-bar dip may revert within the fixed holding period.",
        "evidence": refs, "strategy": "S3", "parameters": {"lookback": lookback, "dip_cents": dip},
        "behavior": "Long or flat, with bounded positions and fixed costs.",
        "failure_modes": ["inactivity", "persistent drift", "execution costs"],
        "evaluation": "strategy-lab-forward-folds-v1", "baselines": list(lab.BASELINES),
        "uncertainty": "Synthetic fixture results have no real-market inference.",
        "acceptance": "Base scenario aggregate exceeds cash and EMA with at least one closed trade.",
    }


def propose(config, refs, cycle):
    return proposal_template(config, refs, cycle)


def validate_proposal(raw, cfg, refs, cycle):
    expected = proposal_template(cfg, refs, cycle)
    if not isinstance(raw, dict) or raw.keys() != expected.keys():
        raise Stop("proposal_schema_rejected")
    for key in expected:
        if encode(raw[key]) != encode(expected[key]):
            raise Stop(f"proposal_{key}_rejected")
    params = expected["parameters"]
    return lab.configuration({**lab.DEFAULT_CONFIG, "lookbacks": [params["lookback"]],
                              "dip_cents": [params["dip_cents"]]})


def numerical_evaluation(batch):
    from azworxquant.v6.quantitative_benchmark import strategy_comparison

    quantitative = strategy_comparison(batch)
    comparison = quantitative["comparison"]
    base = {item["strategy"]: item for item in comparison if item["scenario"] == "base"}
    challenger = base["S3"]
    accepted = challenger["closed_trades"] > 0 and all(
        Decimal(challenger["net_pnl_usd"]) > Decimal(base[key]["net_pnl_usd"]) for key in ("S0", "S1"))
    return {"batch": batch["id"], "comparison": comparison, "challenger": challenger,
            "criteria_met": accepted, "status": "synthetic-only", "quantitative": quantitative}


def publish_memory(root, evaluation, evidence, critique, dataset_sha256=lab.FIXTURE_SHA):
    challenger = evaluation["challenger"]
    record = {
        "observe": {"run": evidence["source"]["sha256"]},
        "record": {"dataset": dataset_sha256, "batch": evaluation["batch"]},
        "evaluate": {"challenger": challenger},
        "propose": {"strategy_candidate": "S3",
                    "status": "unvalidated" if evaluation["criteria_met"] else "rejected"},
        "reflect": {"lesson": critique["lesson"], "contradiction": "Synthetic results do not authorize promotion."},
        "validate": {"rollback_reference": challenger["runs"][0]},
    }
    memory = root / "memory.sqlite"
    safe_file(root, "experiments.sqlite")
    if memory.is_symlink():
        raise ValueError("unsafe memory artifact")
    experiment_id = register_experiment(root / "experiments.sqlite", record)
    result = ingest_experiment(memory, experiment_id, record)
    episode = result["episode_id"]
    return {"experiment_id": experiment_id, "episode_id": episode,
            "failure": any(ep["episode_id"] == episode for ep in museum_of_failures(memory)),
            "graph_links": len(build_knowledge_graph(memory).successors(f"episode:{episode}"))}


def read_batch(root, key):
    with open_readonly(root, "experiments.sqlite") as db:
        return lab.read_experiment(db, key)


@contextmanager
def session_owner(root):
    path = root / ".session-lock.sqlite"
    if path.is_symlink():
        raise ValueError("unsafe session lock")
    with closing(sqlite3.connect(path, timeout=0)) as lock:
        lock.execute("BEGIN EXCLUSIVE")
        yield


def run(root, cfg, *, stage_changed=lambda _: None, cancelled=lambda: False,
        after_checkpoint=lambda _: None, sources=None, supervisor_deadline=None):
    """Run under the terminal supervisor's exclusive workspace ownership."""
    checkpoint = root / "orchestrator.sqlite"
    for suffix in ("", "-journal", "-wal", "-shm"):
        if checkpoint.with_name(checkpoint.name + suffix).is_symlink():
            raise ValueError("unsafe checkpoint path")
    with session_owner(root), closing(sqlite3.connect(checkpoint)) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("CREATE TABLE IF NOT EXISTS checkpoints(sequence INTEGER PRIMARY KEY, payload TEXT, seal TEXT UNIQUE)")
        db.execute("CREATE TABLE IF NOT EXISTS pending(cycle INTEGER, stage TEXT, started TEXT)")
        records = read_trace(db, root.name, cfg)
        pending = db.execute("SELECT cycle,stage,started FROM pending").fetchone()
        if pending:
            if pending[:2] != position(records):
                raise ValueError("pending checkpoint does not match trace")
            if pending[1] == "council" and cfg.mode in ("mock", "configured-mock", "configured-external"):
                append(db, records, root.name, cfg, pending[1], pending[0], {}, started=pending[2],
                       seconds=None, status="failed", mode="mock", error="uncertain_provider_attempt")
        deadline = monotonic() + max(0, cfg.wall_seconds - sum(r["seconds"] or 0 for r in records))
        if supervisor_deadline is not None:
            deadline = min(deadline, supervisor_deadline)
        def guard():
            if cancelled():
                raise Stop("operator_cancelled")
            if monotonic() >= deadline:
                raise Stop("runtime_limit_exceeded")

        while (target := position(records)) is not None:
            cycle, stage = target
            started, begin = now(), monotonic()
            stage_changed(stage)
            with db:
                db.execute("DELETE FROM pending")
                db.execute("INSERT INTO pending VALUES (?,?,?)", (cycle, stage, started))
            status, mode, error = "completed", "deterministic", None
            try:
                if stage != "terminal":
                    guard()
                output = perform(root, cfg, records, cycle, stage, deadline=deadline, guard=guard, sources=sources or {})
                mode = output.get("mode", mode)
                if stage == "council" and output["stop"]:
                    error, status = output["stop"], "failed"
            except Stop as exc:
                error = str(exc)
                status = "unavailable" if error == "required_evidence_unavailable" else "failed"
                output = {"stop": error}
            except TimeoutError:
                error = "runtime_limit_exceeded"
                status, output = "failed", {"stop": error}
            except (ValueError, OSError, sqlite3.Error, KeyError, TypeError):
                error = "integrity_validation_failed"
                status, output = "failed", {"stop": error}
            append(db, records, root.name, cfg, stage, cycle, output, started=started,
                   seconds=monotonic() - begin, status=status, mode=mode, error=error)
            after_checkpoint(records[-1])
        return records


def mock_transport(profile, _path, _key, body):
    request = json.loads(body)
    summary = {"summary": f"{profile.id} reviewed its synthetic role inputs.", "limits_mutable": False}
    return encode({"model": request["model"], "choices": [{"finish_reason": "stop",
                   "message": {"content": encode(summary)}}]}).encode()



def council(cfg, history, evidence, forecast, available, guard):
    from azworxquant.v6.ai_gateway import (
        AIGateway, AttemptError, Limits, Pricing, ProviderProfile, Registry, ResearchInput, Route, TRANSIENT,
    )

    class MockGateway(AIGateway):
        def _key(self, profile):
            return "synthetic-" + profile.id

    prior = [r["output"]["usage"] for r in history if r["stage"] == "council" and "usage" in r["output"]]
    requests = cfg.request_budget - sum(u["attempts"] for u in prior)
    tokens = cfg.token_budget - sum(u["charged_tokens"] for u in prior)
    limits = Limits(requests, tokens, cfg.cost_budget)
    spent = [event for row in history if row["stage"] == "council" for event in row["output"].get("attempts", ())]
    profiles = {
        name: ProviderProfile(name, name, "openai-compatible", ("chat", "structured_output"),
                              f"http://127.0.0.1:{port}/v1", f"AQ_MOCK_{port}",
                              {"research-v1": Pricing("free")}, "research-v1",
                              Limits(max(0, cfg.provider_request_budget - sum(e["provider"] == name for e in spent)),
                                     tokens, cfg.cost_budget),
                              enabled=True, execution="local")
        for name, port in (("mock-a", 19001), ("mock-b", 19002))
    }
    routes = {}
    for role, primary in zip(ROLES, cfg.routes):
        chain = (primary,) if role not in cfg.fallback_roles else (primary, "mock-b" if primary == "mock-a" else "mock-a")
        routes[role] = tuple(Route(provider, "research-v1") for provider in chain)
    gateway = MockGateway(Registry("free-only", limits, profiles, routes), transport=mock_transport)
    count = len(evidence["structure"])
    notes = {
        "MacroAnalyst": "No matched macro observations are available.",
        "StructureAnalyst": f"Observed {count} confirmed structure events in the development session.",
        "PredictionAnalyst": (f"Resolved {forecast.get('resolved', 0)} same-session statistical origins."
                              if available["forecast"] else "No matched resolved forecasts are available."),
        "RiskReviewer": "Use fixed long/flat policy and matched stress scenarios.",
        "ChallengerProposer": "Compare the next approved parameter pair with matched baselines.",
        "Evaluator": "Numerical comparison is pending replay.",
        "ReflectionArchivist": "Publication requires verified replay references.",
    }
    opinions, stop = [], None
    for role in ROLES:
        try:
            guard()
        except Stop as exc:
            stop = str(exc)
            break
        source = {"MacroAnalyst": "macro", "PredictionAnalyst": "forecast",
                  "StructureAnalyst": "structure"}.get(role)
        if source and not available[source] and cfg.mode == "deterministic":
            opinions.append({"role": role, "mode": "unavailable", "summary": notes[role]})
            continue
        if cfg.mode == "deterministic":
            opinions.append({"role": role, "mode": "deterministic", "summary": notes[role]})
            continue
        item = ResearchInput(lab.digest(evidence), lab.FIXTURE_SHA, evidence["bars"], count, 0, 0,
                             last_close_cents=int(Decimal(evidence["closes"][-1]) * 100),
                             previous_close_cents=int(Decimal(evidence["closes"][-2]) * 100),
                             benchmark=(("matched", forecast.get("resolved", 0)),))
        if source and not available[source]:
            item = ResearchInput(item.experiment_id, item.dataset_sha256, 0, 0, 0, 0)
        for index, route in enumerate(routes[role]):
            try:
                guard()
                summary, _, meta = gateway._execute(
                    route, "structured_output", role, item, fallback=bool(index), single_attempt=True)
                opinions.append({"role": role, "mode": "mock", "summary": summary, "provider": meta["provider"],
                                 "model": meta["returned_model"], "evidence_available": not source or available[source]})
                stop = None
                break
            except (AttemptError, Stop) as exc:
                stop = str(exc)
                if stop == "budget_exhausted":
                    usage = gateway.usage_report()
                    if not usage["session"]["remaining_requests"]:
                        stop = "request_budget_exhausted"
                    elif not usage["providers"][route.provider]["remaining_requests"]:
                        stop = "provider_request_budget_exhausted"
                    else:
                        stop = "token_budget_exhausted"
                if stop not in TRANSIENT and stop != "provider_request_budget_exhausted":
                    break
        if stop:
            opinions.append({"role": role, "mode": "failed", "error": stop})
            break
    report = gateway.usage_report()
    return {"opinions": opinions, "usage": report["session"], "attempts": report["events"],
            "mode": cfg.mode, "stop": stop}


def resolved_forecast(market):
    from datetime import datetime

    from azworxquant.v6.forecast_data import ForecastRequest, MINUTE, Observation
    from azworxquant.v6.forecast_lab import baseline_candidates, origins

    rows = tuple(Observation(datetime.fromisoformat(row["start"]), datetime.fromisoformat(row["available_at"]),
                             float(row["close"])) for row in market["observations"])
    cutoff = datetime.fromisoformat(market["available_at"])
    pairs = {row.start: row for row in rows}
    candidates = baseline_candidates("mean")
    output = []
    for window in origins(rows, 6, 1):
        outcome = pairs.get(window[-1].start + MINUTE)
        if outcome is None or not window[-1].available_at < outcome.available_at <= cutoff:
            continue
        for model in candidates:
            req = ForecastRequest(model.provider, model.model, "sideways", "development", market["source"]["sha256"],
                                  window, window[-1].available_at, 1, execution="statistical")
            values, _ = model.predict(req)
            point, = values.points
            error = abs(Decimal(str(outcome.close)) - Decimal(str(point)))
            output.append({"model": model.model, "origin": req.origin.isoformat(),
                           "resolved_at": outcome.available_at.isoformat(), "absolute_error_usd": str(error)})
    return {"available": bool(output), "source_sha256": market["source"]["sha256"],
            "available_at": market["available_at"], "resolved": len(output) // 2,
            "uncertainty": "Predictive intervals and matched Chronos outcomes are unavailable.",
            "outcomes": output}


def perform(root, cfg, history, cycle, stage, *, deadline=None, guard=lambda: None, sources=None):
    def record(name, number=0):
        return next(row for row in history if row["stage"] == name and row["cycle"] == number)

    current = cfg.dataset == aligned.DATASET
    sources = sources or {}
    if stage == "terminal":
        last = history[-1]
        return {"stop": last["error"] or last["output"]["stop"],
                "completed_cycles": sum(r["stage"] == "reflection" and r["status"] == "completed" for r in history)}
    if stage == "initialization":
        output = {"session": root.name, "config": checkpoint_config(cfg), "strategies": [*lab.BASELINES, "S3"]}
        if cfg.mode in ("configured-mock", "configured-external"):
            output["provider_binding"] = source_binding(sources, mode=cfg.mode)
        if current and "chronos" in cfg.enabled_evidence and sources.get("chronos"):
            output["chronos_source_sha256"] = source_digest(sources["chronos"], 256 * 1024)
        return output
    recipe, sessions = lab.fixture()
    session = sessions[0]
    dataset = aligned.FINGERPRINT if current else lab.FIXTURE_SHA
    identity = aligned.Identity(root.name, dataset, lab.digest(checkpoint_config(cfg)),
                                session.descriptor()["sha256"], session.end.isoformat())
    if current and aligned.aligned_recipe()["development_session"] != session.id:
        raise Stop("integrity_validation_failed")
    if stage == "provenance":
        from datetime import datetime

        boundary = datetime.fromisoformat(recipe["sealed_holdout"]["start_utc"])
        for index, evaluation in enumerate(sessions[1:], 1):
            lab.validate_fold(sessions[:index], evaluation, boundary)
        risk = lab.experiment_manifest(lab.configuration(lab.DEFAULT_CONFIG), recipe, sessions)["risk_policy_sha256"]
        return {"dataset_sha256": dataset, "source": session.descriptor(), "risk_policy_sha256": risk,
                **({"identity": asdict(identity)} if current else {})}
    if record("provenance")["output"]["source"] != session.descriptor():
        raise Stop("integrity_validation_failed")
    if stage == "observations":
        return {"source": session.descriptor(), "partition": "development", "cutoff": session.end.isoformat()}
    if stage == "features":
        market = prepare_market(session)
        return aligned.envelope(identity, "market", market, observed_at=identity.cutoff,
                                available_at=identity.cutoff, artifact_sha256=identity.market_sha256) if current else market
    market = record("features")["output"]
    if current:
        market = aligned.verify(identity, market)
    if (market["partition"] != "development" or market["source"] != session.descriptor()
            or market["available_at"] != session.end.isoformat()):
        raise Stop("integrity_validation_failed")
    if current:
        return perform_aligned(root, cfg, history, cycle, stage, record, identity, market, recipe, sessions,
                               sources, deadline, guard)
    if stage == "macro" or (stage == "forecast" and stage not in cfg.enabled_evidence):
        return {"source": stage, "available": False, "mode": "unavailable",
                "reason": ("Evidence source disabled." if stage not in cfg.enabled_evidence else
                           "No verified macro release shares the Strategy Lab fixture provenance.")}
    if stage == "forecast":
        return resolved_forecast(market)
    forecast = record("forecast")["output"]
    if forecast["available"] and (forecast["source_sha256"] != market["source"]["sha256"]
                                  or forecast["available_at"] != market["available_at"]):
        raise Stop("integrity_validation_failed")
    refs = [record(name)["id"] for name in ("observations", "features", "forecast")
            if name != "forecast" or forecast["available"]]
    if stage == "council":
        used = [r for r in history if r["stage"] == "experiment" and r["status"] == "completed"]
        if len(used) >= cfg.experiment_budget:
            raise Stop("experiment_budget_exhausted")
        if cycle > len(cfg.lookbacks) * len(cfg.dip_cents):
            raise Stop("no_eligible_new_hypothesis")
        memory = root / "memory.sqlite"
        episodes = []
        if "memory" in cfg.enabled_evidence and memory.exists():
            safe_file(root, "memory.sqlite")
            episodes = [ep for ep in verified_episodes(memory) if ep["dataset_sha256"] == lab.FIXTURE_SHA]
        available = {"market": True, "structure": True, "macro": False,
                     "forecast": forecast["available"], "memory": bool(episodes)}
        if any(not available[source] for source in cfg.required_evidence):
            raise Stop("required_evidence_unavailable")
        output = council(cfg, history, market, forecast, available, guard)
        return {**output, "available": available, "prior_episodes": [ep["episode_id"] for ep in episodes]}
    deliberation = record("council", cycle)
    refs.extend(r["id"] for r in history if r["stage"] == "reflection" and r["cycle"] < cycle)
    if stage == "proposal":
        return propose(cfg, refs, cycle)
    candidate = record("proposal", cycle)["output"]
    config = validate_proposal(candidate, cfg, refs, cycle)
    if stage == "validation":
        previous = [r["output"]["configuration_sha256"] for r in history if r["stage"] == "validation"]
        key = lab.digest(asdict(config))
        if key in previous:
            raise Stop("repeated_proposal")
        return {"configuration_sha256": key, "proposal": record("proposal", cycle)["id"]}
    if stage == "experiment":
        batch, cached = lab.cached_experiment(root / "experiments.sqlite", config, deadline=deadline, before_trial=guard)
        return {"batch": batch, "mode": "cached" if cached else "deterministic", "trials": config.run_count}
    batch = read_batch(root, record("experiment", cycle)["output"]["batch"])
    expected = lab.experiment_manifest(config, recipe, sessions)
    if batch["id"] != lab.digest(expected):
        raise Stop("integrity_validation_failed")
    if stage == "evaluation":
        return numerical_evaluation(batch)
    evaluation = record("evaluation", cycle)["output"]
    if stage == "critique":
        lesson = "Synthetic criterion met under base costs." if evaluation["criteria_met"] else (
            "S3 was inactive or failed to exceed cash and EMA after base execution costs.")
        return {"lesson": lesson, "mode": "deterministic", "evaluation": record("evaluation", cycle)["id"],
                "council": deliberation["id"], "limits_mutable": False}
    if stage == "reflection":
        return publish_memory(root, evaluation, market, record("critique", cycle)["output"])
    return {"stop": "maximum_cycle_count" if cycle >= cfg.max_cycles else None}


def source_digest(path, limit):
    return sha256(safe_file(path.parent, path.name, limit=limit).read_bytes()).hexdigest()


def source_binding(sources, *, mode="configured-mock"):
    keys = ("provider",) if mode == "configured-external" else ("provider", "mock")
    hashes = {}
    for key in keys:
        path = sources.get(key)
        if path is None:
            raise Stop("configured_mock_unavailable" if mode == "configured-mock" else "external_provider_unavailable")
        hashes[key] = source_digest(path, 128 * 1024)
    return hashes


def perform_aligned(root, cfg, history, cycle, stage, record, identity, market, recipe, sessions,
                    sources, deadline, guard):
    from pathlib import Path
    from statistics import fmean

    from azworxquant.v6 import research_intelligence as intel

    if stage == "macro":
        if "macro" not in cfg.enabled_evidence:
            return {"available": False, "mode": "unavailable", "reason": "source_disabled"}
        report = aligned.macro_report(identity)
        if cfg.mode != "configured-external":
            from azworxquant.v6.economic_events import synthetic_evidence

            metrics = synthetic_evidence(sessions[0], report["payload"], identity.cutoff)
            report = aligned.envelope(identity, "macro", {**report["payload"], "economic_event": metrics},
                                      observed_at=identity.cutoff, available_at=identity.cutoff,
                                      artifact_sha256=aligned.FINGERPRINT)
        if cfg.mode != "configured-external" and (public := sources.get("public_macro")):
            from azworxquant.v6.macro_bls import analyst_context, public_snapshot

            context = analyst_context(public_snapshot(public, identity.cutoff))
            report = aligned.envelope(identity, "macro", {**report["payload"], "public_bls": context},
                                      observed_at=identity.cutoff, available_at=identity.cutoff,
                                      artifact_sha256=aligned.FINGERPRINT)
        return report
    if stage == "forecast":
        if "forecast" not in cfg.enabled_evidence:
            return {"available": False, "mode": "unavailable", "reason": "source_disabled"}
        stats = resolved_forecast(market)
        scores = {model: {"mae": fmean(float(row["absolute_error_usd"]) for row in stats["outcomes"]
                                      if row["model"] == model)}
                  for model in ("last-close", "moving-average")}
        chronos_path = Path(sources["chronos"]) if "chronos" in cfg.enabled_evidence and sources.get("chronos") else None
        observed = source_digest(chronos_path, 256 * 1024) if chronos_path else None
        if observed != record("initialization")["output"].get("chronos_source_sha256"):
            raise Stop("chronos_artifact_changed")
        chronos = aligned.chronos_report(chronos_path, market)
        return aligned.envelope(identity, "forecast", {**stats, "scores": scores, "chronos": chronos},
                                observed_at=identity.cutoff, available_at=identity.cutoff)
    macro_record, forecast_record = (record(name)["output"] for name in ("macro", "forecast"))
    macro = aligned.verify(identity, macro_record) if "id" in macro_record else macro_record
    forecast = aligned.verify(identity, forecast_record) if "id" in forecast_record else forecast_record
    refs = [record("features")["output"]["id"]]
    refs += [row["id"] for row in (macro_record, forecast_record) if "id" in row]
    if stage == "council":
        if sum(r["stage"] == "experiment" and r["status"] == "completed" for r in history) >= cfg.experiment_budget:
            raise Stop("experiment_budget_exhausted")
        memory = intel.reuse(root, cfg, identity, market, record("initialization")["started"])
        previous = [r["output"]["parameters"] for r in history if r["stage"] == "proposal" and r["status"] == "completed"]
        seen = previous + [item["development"]["parameters"] for item in memory]
        candidates = [{"lookback": a, "dip_cents": b} for a, b in product(cfg.lookbacks, cfg.dip_cents)
                      if {"lookback": a, "dip_cents": b} not in seen]
        if not candidates:
            raise Stop("no_eligible_new_hypothesis")
        available = {"market": True, "structure": True, "macro": bool(macro.get("observations")),
                     "forecast": forecast.get("available", False), "chronos": forecast.get("chronos", {}).get("available", False),
                     "memory": bool(memory)}
        if any(not available[k] for k in cfg.required_evidence):
            raise Stop("required_evidence_unavailable")
        causal_memory = [{"episode": item["episode"], "session": item["source_session"],
                          **item["development"]} for item in memory]
        citations = refs + [item["id"] for item in memory]
        citation_sources = [{"source": "features", "bars": market["bars"],
                             "structure_events": len(market["structure"])}]
        if "id" in macro_record:
            citation_sources.append({"source": "macro", "observations": len(macro.get("observations", {}))})
        if "id" in forecast_record:
            citation_sources.append({"source": "forecast", "resolved": forecast.get("resolved", 0)})
        citation_sources.extend({"source": "development memory", "episode": item["episode"]} for item in memory)
        proposal_evidence = {
            key: {**source, "reference": ref}
            for (key, ref), source in zip(evidence_ids(citations).items(), citation_sources, strict=True)
        }
        scoped = {
            "MacroAnalyst": {"observations": {key: value["actual"] for key, value in macro.get("observations", {}).items()},
                             "missing": macro.get("missing", []), "stale": macro.get("stale", [])},
            "StructureAnalyst": {"bars": market["bars"], "events": len(market["structure"]),
                                 "latest_features": market["latest_features"]},
            "PredictionAnalyst": {"resolved": forecast.get("resolved", 0), "statistical": forecast.get("scores"),
                                  "chronos": forecast.get("chronos", {}).get("scores")},
            "RiskReviewer": {"immutable_policy": record("provenance")["output"]["risk_policy_sha256"]},
            "ChallengerProposer": {"candidate_grid": candidate_grid(candidates), "evidence": proposal_evidence,
                                   "memory": causal_memory},
            "Evaluator": {"development_experiments": len(causal_memory), "independent_evaluation": False,
                          "verified_development_losses": sum(Decimal(item["net_pnl_usd"]) < 0 for item in causal_memory),
                          "verified_development_inactive": sum(item["closed_trades"] == 0 for item in causal_memory)},
            "ReflectionArchivist": {"prior_episodes": [item["episode"] for item in memory]},
        }
        if cfg.mode != "configured-external" and "economic_event" in macro:
            scoped["MacroAnalyst"]["economic_event"] = macro["economic_event"]
        if cfg.mode != "configured-external" and "public_bls" in macro:
            scoped["MacroAnalyst"]["public_bls"] = macro["public_bls"]
        if cfg.mode == "configured-external":
            if not cfg.external_authorized:
                raise Stop("external_not_authorized")
            if source_binding(sources, mode=cfg.mode) != record("initialization")["output"]["provider_binding"]:
                raise Stop("configured_provider_changed")
            broker_transport = sources.get("broker_transport")
            transport = broker_transport(cycle, deadline) if broker_transport else sources["transport"]
            output = intel.external_council(
                cfg, history,
                intel.external_profile_binding(sources["provider"], paid_authorized=cfg.paid_authorized),
                scoped, transport, guard,
                paid_authorized=cfg.paid_authorized,
                broker_managed=bool(sources.get("broker_managed", False)),
                external_mock=not broker_transport or sources.get("external_mock", True),
                authoritative_broker=bool(broker_transport),
            )
            if output["stop"] == "timeout" and monotonic() >= deadline:
                output["stop"] = "runtime_limit_exceeded"
        elif cfg.mode == "configured-mock":
            if source_binding(sources) != record("initialization")["output"]["provider_binding"]:
                raise Stop("configured_provider_changed")
            output = intel.configured_council(cfg, history, intel.profile_binding(sources["provider"]),
                                             scoped, intel.scripted_transport(sources["mock"]), guard)
        elif cfg.mode == "mock":
            output = council(cfg, history, market, forecast, available, guard)
        else:
            output = {"opinions": [{"role": role, "mode": "deterministic", "summary": encode(scoped[role])}
                                   for role in ROLES], "mode": "deterministic", "stop": None,
                      "attempts": [], "usage": {"attempts": 0, "charged_tokens": 0, "charged_nano_usd": 0}}
        if cfg.mode in ("configured-external", "configured-mock"):
            output["proposal_contract"] = CONTRACT_VERSION
        return {**output, "identity": asdict(identity), "reused_memory": memory, "candidates": candidates,
                "evidence": citations, "role_context_sha256": {role: lab.digest(body) for role, body in scoped.items()},
                "available": available}
    opinion = record("council", cycle)["output"]
    suggestion = opinion.get("suggestion")
    candidates, refs = opinion["candidates"], opinion["evidence"]
    provenance = None
    if opinion.get("proposal_contract") == CONTRACT_VERSION:
        grid, citations = candidate_grid(candidates), evidence_ids(refs)
        try:
            validate_selection(suggestion, grid, citations)
        except ProposalViolation:
            raise Stop("proposal_integrity_failed") from None
        proposer = [row for row in opinion["opinions"] if row["role"] == "ChallengerProposer"]
        if len(proposer) != 1 or proposer[0].get("summary") != suggestion["reasoning"]:
            raise Stop("proposal_integrity_failed")
        parameters = grid[suggestion["candidate_id"]]
        provenance = {
            "contract": opinion["proposal_contract"], "provider": proposer[0]["provider"],
            "model": proposer[0]["model"], "cited_evidence": [citations[key] for key in suggestion["evidence_ids"]],
        }
    elif opinion.get("proposal_contract") is not None:
        raise Stop("proposal_integrity_failed")
    elif suggestion is not None:
        # The original advisory is accepted only when reconstructing a legacy checkpoint.
        parameters = intel.validate_suggestion(suggestion, candidates, refs)["parameters"]
    elif cfg.mode in ("configured-external", "configured-mock"):
        raise Stop("proposal_integrity_failed")
    else:
        parameters = candidates[0]
    template = proposal_template(cfg, refs, 1)
    proposal_source = (opinion.get("mode") if opinion.get("mode") in ("external-ai", "external-mock") and suggestion
                       else ("mock" if suggestion else "deterministic"))
    selected = {**template, "parameters": parameters, "proposal_source": proposal_source,
                "advisory": suggestion, "identity": asdict(identity)}
    if provenance is not None:
        selected["selection_provenance"] = provenance
    if stage == "proposal":
        return selected
    if record("proposal", cycle)["output"] != selected:
        raise Stop("proposal_integrity_failed")
    config = lab.configuration({**lab.DEFAULT_CONFIG, "lookbacks": [parameters["lookback"]],
                               "dip_cents": [parameters["dip_cents"]]})
    if stage == "validation":
        return {"configuration_sha256": lab.digest(asdict(config)), "proposal": record("proposal", cycle)["id"]}
    if stage == "experiment":
        key, cached = lab.cached_experiment(root / "experiments.sqlite", config, deadline=deadline, before_trial=guard)
        return {"batch": key, "mode": "cached" if cached else "deterministic", "trials": config.run_count}
    batch = read_batch(root, record("experiment", cycle)["output"]["batch"])
    if batch["id"] != lab.digest(lab.experiment_manifest(config, recipe, sessions)):
        raise Stop("integrity_validation_failed")
    if stage == "evaluation":
        return {**numerical_evaluation(batch), "population": "repeatedly-explored-synthetic-folds",
                "identity": asdict(identity)}
    evaluation = record("evaluation", cycle)["output"]
    if stage == "critique":
        return {"lesson": ("Candidate met the exploratory criterion." if evaluation["criteria_met"]
                           else "Candidate failed the exploratory base-case criterion."),
                "evaluation": record("evaluation", cycle)["id"], "limits_mutable": False}
    if stage == "reflection":
        published = publish_memory(root, evaluation, market, record("critique", cycle)["output"], identity.dataset_sha256)
        return {**published, "development": intel.development_trial(batch, market), "schema": 2,
                "identity": asdict(identity)}
    return {"stop": "maximum_cycle_count" if cycle >= cfg.max_cycles else None}
