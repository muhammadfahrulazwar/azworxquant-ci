"""Verified reuse and profile-routed advisory proposals for aligned research."""

from contextlib import closing
from dataclasses import asdict, replace
import json
import re
import sqlite3

from azworxquant.v6 import research_evidence as evidence, strategy_lab as lab
from azworxquant.v6.ai_gateway import (
    AIGateway, AttemptError, Limits, ResearchInput, ROLES, TRANSIENT, fields, load_registry,
)
from azworxquant.v6.council import verified_experiments
from azworxquant.v6.learning import verified_episodes, verified_lessons
from azworxquant.v6.macro import utc
from azworxquant.v6.ledger import encode
from azworxquant.v6.terminal_jobs import open_readonly, safe_file

SESSION_ID = re.compile(r"^[a-f0-9]{32}$")
TEXT = ("hypothesis", "expected", "limitations", "falsification")


def development_trial(batch, market):
    rows = [row for row in batch["evidence"]["rows"]
            if row["spec"]["partition"] == "development" and row["spec"]["session"] == market["source"]["id"]]
    row, = rows
    if row["spec"]["session_sha256"] != market["source"]["sha256"]:
        raise ValueError("development trial provenance mismatch")
    return {"trial": row["id"], "parameters": row["spec"]["parameters"],
            "net_pnl_usd": row["outcome"]["metrics"]["net_pnl_usd"],
            "closed_trades": row["outcome"]["metrics"]["closed_trades"]}


def reuse(root, cfg, identity, market, research_started):
    from azworxquant.v6.orchestrator import configuration, read_batch, read_trace

    source_ids = cfg.memory_sessions
    if not source_ids:
        return []
    jobs = safe_file(root.parent, "jobs.sqlite")
    results = {}
    with closing(sqlite3.connect(jobs.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        for source_id in source_ids:
            row = db.execute("SELECT spec,state,ended FROM jobs WHERE id=?", (source_id,)).fetchone()
            if not row or row[1] != "completed" or not utc(row[2]) <= utc(research_started):
                raise ValueError("ineligible or future memory source")
            spec = json.loads(row[0])
            if source_id == root.name or spec["kind"] != "orchestrator":
                raise ValueError("invalid memory source")
            source = configuration(spec["session"])
            if (source.dataset != cfg.dataset or source.policy != cfg.policy
                    or source.lookbacks != cfg.lookbacks or source.dip_cents != cfg.dip_cents):
                raise ValueError("incompatible memory research configuration")
            folder = root.parent / source_id
            if folder.resolve() != folder:
                raise ValueError("unsafe memory location")
            with open_readonly(folder, "orchestrator.sqlite") as checkpoints:
                trace = read_trace(checkpoints, source_id, source)
            receipt = json.loads(safe_file(folder, "result.json", limit=4096).read_bytes())
            if not trace or trace[-1]["stage"] != "terminal" or trace[-1]["id"] != receipt["checkpoint"]:
                raise ValueError("source checkpoint integrity failed")
            provenance = next(r["output"] for r in trace if r["stage"] == "provenance")
            if (provenance["dataset_sha256"] != identity.dataset_sha256
                    or provenance["source"]["sha256"] != identity.market_sha256
                    or utc(provenance["source"]["end"]) > utc(identity.cutoff)):
                raise ValueError("incompatible or future source dataset")
            reflections = [r for r in trace if r["stage"] == "reflection" and r["status"] == "completed"]
            if not reflections:
                raise ValueError("source contains no eligible episodes")
            memory = safe_file(folder, "memory.sqlite")
            episodes = {ep["episode_id"]: ep for ep in verified_episodes(memory)}
            verified_lessons(memory)
            with open_readonly(folder, "experiments.sqlite") as database:
                registered = {row["id"]: row for row in verified_experiments(database)}
            for reflection in reflections:
                publication = reflection["output"]
                ep = episodes.get(publication["episode_id"])
                entry = registered.get(publication["experiment_id"])
                if (not ep or not entry or ep["experiment_id"] != entry["id"]
                        or ep["dataset_sha256"] != identity.dataset_sha256
                        or utc(ep["created_utc"]) > utc(research_started)):
                    raise ValueError("missing, future or incompatible episode")
                artifact = read_batch(folder, entry["record"]["batch"])
                manifest = artifact["evidence"]["manifest"]
                if (manifest["dataset"]["recipe_sha256"] != lab.FIXTURE_SHA
                        or manifest["risk_policy_sha256"] != provenance["risk_policy_sha256"]
                        or manifest["software_sha256"] != lab.software_identity()):
                    raise ValueError("incompatible experiment policy or software")
                trial = development_trial(artifact, market)
                if publication["development"] != trial:
                    raise ValueError("incompatible development publication")
                key = lab.digest([identity.dataset_sha256, artifact["id"], trial["trial"]])
                results.setdefault(key, {"id": key, "schema": 2, "source_session": source_id,
                                         "episode": ep["episode_id"], "experiment": entry["id"],
                                         "batch": artifact["id"], "available_at": provenance["source"]["end"],
                                         "published_at": ep["created_utc"], "development": trial})
    return list(results.values())


def validate_suggestion(raw, candidates, refs):
    fields(raw, ("strategy", "parameters", "evidence", *TEXT))
    params = raw["parameters"]
    fields(params, ("lookback", "dip_cents"))
    if (raw["strategy"] != "S3" or any(type(v) is not int for v in params.values())
            or params not in candidates):
        raise ValueError("candidate is outside the approved grid")
    cited = raw["evidence"]
    if (not isinstance(cited, list) or not 1 <= len(cited) <= len(refs)
            or any(not isinstance(ref, str) or ref not in refs for ref in cited) or len(set(cited)) != len(cited)):
        raise ValueError("invalid proposal evidence")
    for key in TEXT:
        value = raw[key]
        if (not isinstance(value, str) or not 1 <= len(value.strip()) <= 160 or not value.isprintable()
                or re.search(r"https?://|[`<>]|\b(import|exec|eval|select|insert|drop|subprocess)\s*[(;]", value, re.I)):
            raise ValueError("invalid advisory narrative")
    return raw


def profile_binding(path):
    config = load_registry(path)
    if config.mode != "free-only" or not config.routes:
        raise ValueError("configured mock requires free-only structured routes")
    for chain in config.routes.values():
        for route in chain:
            profile = config.providers[route.provider]
            if (not profile.enabled or profile.protocol != "openai-compatible"
                    or profile.models[route.model].tier != "free" or profile.models_path is not None):
                raise ValueError("configured mock requires enabled, explicitly allowlisted free routes")
    return config


def external_profile_binding(path, *, paid_authorized=False):
    config = load_registry(path)
    if config.mode not in ("free-only", "subscription-allowed", "budget-controlled") or not config.routes:
        raise ValueError("configured external requires authorized structured routes")
    if config.mode == "budget-controlled" and not paid_authorized:
        raise ValueError("paid external usage requires explicit operator authorization")
    for chain in config.routes.values():
        for route in chain:
            profile = config.providers[route.provider]
            if not profile.enabled or profile.protocol != "openai-compatible":
                raise ValueError("configured external requires enabled openai-compatible routes")
            tier = profile.models[route.model].tier
            if tier == "unknown":
                raise ValueError("unknown pricing model cannot be used")
            if tier == "paid" and not paid_authorized:
                raise ValueError("paid external model requires explicit operator authorization")
    return config


def _remaining_limits(limits, used):
    return Limits(
        max(0, limits.requests - sum(item["attempts"] for item in used)),
        max(0, limits.tokens - sum(item["charged_tokens"] for item in used)),
        max(0, limits.spend_nano_usd - sum(item.get("charged_nano_usd", 0) for item in used)),
    )


def _run_gateway_council(cfg, registry, scoped, gateway, mode_label, guard):
    from azworxquant.v6.orchestrator import Stop

    opinions, suggestion, stop = [], None, None
    for role in ROLES:
        item = ResearchInput("aligned", evidence.FINGERPRINT, 0, 0, 0, 0, scoped=json.loads(encode(scoped[role])))
        for index, route in enumerate(registry.routes[role]):
            try:
                guard()
                value, latency, meta = gateway._execute(
                    route, "structured_output", role, item, fallback=bool(index), single_attempt=True)
                if role == "ChallengerProposer":
                    suggestion = value
                    value = value["reasoning"]
                opinions.append({"role": role, "mode": mode_label, "provider": meta["provider"],
                                 "model": meta["returned_model"], "summary": value, "latency_ms": latency})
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
    usage = gateway.usage_report()
    return {"opinions": opinions, "suggestion": suggestion, "mode": mode_label, "stop": stop,
            "attempts": usage["events"], "usage": usage["session"], "providers": usage["providers"]}


def configured_council(cfg, history, registry, scoped, transport, guard):
    class MockGateway(AIGateway):
        def _key(self, profile):
            return "offline-mock-credential:" + profile.id

    prior = [row["output"] for row in history if row["stage"] == "council" and "usage" in row["output"]]
    cap = Limits(min(cfg.request_budget, registry.limits.requests), min(cfg.token_budget, registry.limits.tokens))
    profiles = {
        name: replace(profile, limits=_remaining_limits(
            Limits(min(cfg.provider_request_budget, profile.limits.requests), profile.limits.tokens),
            [item["providers"][name] for item in prior]))
        for name, profile in registry.providers.items()
    }
    gateway = MockGateway(replace(registry, limits=_remaining_limits(cap, [r["usage"] for r in prior]), providers=profiles),
                          transport=transport)
    return _run_gateway_council(cfg, registry, scoped, gateway, "mock", guard)


def external_council(cfg, history, registry, scoped, transport, guard, *, paid_authorized=False, broker_managed=False,
                     external_mock=True, authoritative_broker=False):
    class BrokerGateway(AIGateway):
        def _key(self, profile):
            if broker_managed:
                return "broker-managed-credential:" + profile.id
            return super()._key(profile)

    prior = [row["output"] for row in history if row["stage"] == "council" and "usage" in row["output"]]
    cap = Limits(
        min(cfg.request_budget, registry.limits.requests),
        min(cfg.token_budget, registry.limits.tokens),
        min(getattr(cfg, "cost_budget", 0), registry.limits.spend_nano_usd),
    )
    profiles = {
        name: replace(profile, limits=_remaining_limits(
            Limits(min(cfg.provider_request_budget, profile.limits.requests), profile.limits.tokens, profile.limits.spend_nano_usd),
            [item["providers"][name] for item in prior]))
        for name, profile in registry.providers.items()
    }
    gateway = BrokerGateway(
        replace(registry, limits=_remaining_limits(cap, [r["usage"] for r in prior]), providers=profiles),
        paid_authorized=paid_authorized,
        transport=transport, broker_managed=authoritative_broker, strict_usage=True,
    )
    gateway._mock = external_mock or not broker_managed
    mode_label = "external-mock" if gateway._mock else "external-ai"
    return _run_gateway_council(cfg, registry, scoped, gateway, mode_label, guard)


def scripted_transport(path):
    data = json.loads(safe_file(path.parent, path.name, limit=16 * 1024).read_bytes())
    fields(data, ("candidate_index",), ("unsafe",))
    index = data["candidate_index"]
    if type(index) is not int or not 0 <= index <= 8 or type(data.get("unsafe", False)) is not bool:
        raise ValueError("invalid controlled mock script")

    def exchange(profile, _path, _key, body):
        request = json.loads(body)
        role = request["messages"][0]["content"].split("Role: ")[1].split(".")[0]
        scoped = json.loads(request["messages"][1]["content"])
        result = {"limits_mutable": False, "summary": f"{role} reviewed its scoped development evidence."}
        if role == "ChallengerProposer":
            grid = list(scoped["candidate_grid"])
            result = {
                "candidate_id": "invalid" if data.get("unsafe") else grid[min(index, len(grid) - 1)],
                "evidence_ids": list(scoped["evidence"])[:1],
                "reasoning": "A different lookback may change dip timing in the development fixture.",
            }
        model = profile.model_aliases.get(request["model"], request["model"])
        return json.dumps({"model": model, "choices": [{"finish_reason": "stop",
                           "message": {"content": json.dumps(result)}}]}).encode()

    return exchange
