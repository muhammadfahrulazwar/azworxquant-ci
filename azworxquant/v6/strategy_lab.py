"""Bounded, forward-only experiments for the synthetic XAU/USD Strategy Lab."""
from contextlib import closing
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from decimal import Decimal, localcontext
import json
from itertools import product
from pathlib import Path
import sqlite3
import sys
from time import perf_counter

from azworxquant.market_data.core import checksum
from azworxquant.v6.ledger import encode
from azworxquant.v6.quotes import parse_fixture, EST
from azworxquant.v6.scalping import RiskPolicy, STOP, COOLDOWN, MAX_HOLD, SIGNAL_TTL
from azworxquant.v6.strategy_execution import SCENARIOS
from azworxquant.v6.strategy_features import FEATURES, STRATEGIES, LOOKBACKS, DIPS, OPTIONAL_FEATURES

FIXTURE = Path(__file__).resolve().parents[2] / "fixtures/strategy_lab_v1.json"
FIXTURE_SHA = "121d3e3df0ca8ce8c0bdc68248e2e5b106b5c499ed8e88a7bcac2aec11d2bad2"
BASELINES = ("S0", "S1", "S2")
SESSION_COUNT = 4
EMBARGO = timedelta(minutes=1)
DEFAULT_CONFIG = {
    "lookbacks": [3, 5, 8], "dip_cents": [20], "features": list(OPTIONAL_FEATURES),
    "max_runs": 96, "wall_seconds": 20, "memory_mib": 256, "concurrency": 1,
}


def digest(value):
    return checksum(encode(value).encode())


@dataclass(frozen=True)
class Configuration:
    lookbacks: tuple
    dip_cents: tuple
    features: tuple
    max_runs: int
    wall_seconds: int
    memory_mib: int
    concurrency: int

    @property
    def variations(self):
        return tuple({"lookback": lookback, "dip_cents": dip}
                     for lookback, dip in product(self.lookbacks, self.dip_cents))

    @property
    def run_count(self):
        return (SESSION_COUNT - 1) * (len(self.variations) + (len(BASELINES) + 1) * len(SCENARIOS))


def configuration(raw):
    if not isinstance(raw, dict) or raw.keys() != DEFAULT_CONFIG.keys():
        raise ValueError("only approved research configuration fields are permitted")
    def enum_grid(key, allowed, *, empty=False):
        values = raw[key]
        if (not isinstance(values, (list, tuple)) or (not values and not empty)
                or len(values) > len(allowed) or any(type(v) is not type(allowed[0]) or v not in allowed for v in values)
                or len(set(values)) != len(values)):
            raise ValueError("invalid research grid or features")
        return tuple(sorted(values))
    def limit(key, lower, upper):
        value = raw[key]
        if type(value) is not int or not lower <= value <= upper:
            raise ValueError("invalid research resource budget")
        return value
    config = Configuration(
        enum_grid("lookbacks", LOOKBACKS), enum_grid("dip_cents", DIPS),
        enum_grid("features", OPTIONAL_FEATURES, empty=True), limit("max_runs", 1, 96),
        limit("wall_seconds", 1, 30), limit("memory_mib", 128, 512), limit("concurrency", 1, 1),
    )
    if len(config.variations) > 3 or config.run_count > config.max_runs:
        raise ValueError("experiment grid exceeds run budget")
    return config


@dataclass(frozen=True)
class Session:
    id: str
    regime: str
    ticks: tuple

    @property
    def start(self):
        return self.ticks[0].event_utc

    @property
    def end(self):
        return self.ticks[-1].event_utc

    def descriptor(self):
        return {"id": self.id, "regime": self.regime, "start": self.start.isoformat(),
                "end": self.end.isoformat(), "quotes": len(self.ticks), "sha256": self.ticks[0].source_sha256}


def fixture():
    raw = FIXTURE.read_bytes()
    if checksum(raw) != FIXTURE_SHA:
        raise ValueError("strategy fixture integrity failed")
    recipe = json.loads(raw)
    sessions = []
    for item in recipe["sessions"]:
        phase = item["phase"]
        start = datetime.fromisoformat(item["date"] + "T09:00:00").replace(tzinfo=EST)
        rows = []
        for minute in range(recipe["minutes_per_session"]):
            # Integer-cent triangle waves at distinct amplitudes and slopes.
            ramp = abs((minute + phase + recipe["seed"]) % 12 - 6) - 3
            amplitudes = {"ranging": 15, "trend": 8, "volatility": 8 if minute < 28 else 34, "mixed": 20}
            drift = (2 * minute if item["regime"] == "trend" else
                     -minute if item["regime"] == "mixed" and minute >= 32 else 0)
            bid = 200000 + phase * 300 + ramp * amplitudes[item["regime"]] + drift
            for offset, change in ((0, 0), (150, 1), (1500, -3), (30000, 0)):
                stamp = start + timedelta(minutes=minute, milliseconds=offset)
                p = bid + change
                rows.append(f"{stamp:%Y%m%d %H%M%S}{stamp.microsecond // 1000:03d},"
                            f"{Decimal(p).scaleb(-2):.2f},{Decimal(p + 18).scaleb(-2):.2f},0")
        data = parse_fixture(("\n".join(rows) + "\n").encode("ascii"))
        sessions.append(Session(item["date"], item["regime"], data))
    return recipe, tuple(sessions)


def validate_fold(train, evaluation, sealed_start):
    """Disjoint whole sessions with a minimum embargo; every position resets at the cut."""
    if (not train or len({s.id for s in (*train, evaluation)}) != len(train) + 1
            or any(a.end + EMBARGO > b.start for a, b in zip((*train, evaluation), (*train, evaluation)[1:]))
            or evaluation.end >= sealed_start):
        raise ValueError("contaminated chronological research boundary")


def limits(config):
    """The worker owns the process; never lower limits on the web server."""
    try:
        import resource
    except ImportError:
        return False
    maximum = config.memory_mib * 1024**2
    hard = resource.getrlimit(resource.RLIMIT_AS)[1]
    resource.setrlimit(resource.RLIMIT_AS, (maximum if hard == resource.RLIM_INFINITY else min(maximum, hard), hard))
    return True


def peak_memory():
    try:
        import resource
    except ImportError:
        return None
    units = 1 if sys.platform == "darwin" else 1024
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * units


def software_identity():
    paths = ("strategy_lab.py", "strategy_execution.py", "strategy_features.py", "assumptions.py",
             "runtime.py", "scalping.py", "candles.py", "quotes.py", "structure.py")
    return digest({name: checksum(Path(__file__).with_name(name).read_bytes()) for name in paths})


def experiment_manifest(config, recipe, sessions):
    from azworxquant.v6.strategy_features import registry
    policy = {**asdict(RiskPolicy()), "max_entries": RiskPolicy.max_entries, "stop_usd": STOP,
              "cooldown_s": COOLDOWN.total_seconds(), "max_hold_s": MAX_HOLD.total_seconds(),
              "signal_ttl_s": SIGNAL_TTL.total_seconds()}
    return {
        "schema": 1, "instrument": "XAU/USD.V6SIM", "synthetic": True,
        "engine": "stdlib-reference-lab-v1", "engine_version": 1, "software_sha256": software_identity(),
        "configuration": asdict(config), "configuration_sha256": digest(asdict(config)),
        "registry": registry(), "risk_policy": json.loads(encode(policy)), "risk_policy_sha256": digest(policy),
        "dataset": {"recipe_sha256": FIXTURE_SHA, "sessions": [s.descriptor() for s in sessions],
                    "seed": recipe["seed"], "sealed_holdout": recipe["sealed_holdout"]},
        "protocol": {"selection": "maximize sum of earlier base net PnL; lower parameters break ties",
                     "embargo_seconds": EMBARGO.total_seconds(), "labels": "none", "fit": "none",
                     "state": "fresh per session, no future quotes or carry across cuts",
                     "fill_model": "first later observed quote after latency; price on executable side including slip"},
        "scenarios": SCENARIOS,
    }


def build_experiment(config, *, deadline=None, before_trial=lambda: None):
    from azworxquant.v6.runtime import _run_reference_slice

    started = perf_counter()
    deadline = min(started + config.wall_seconds, deadline) if deadline is not None else started + config.wall_seconds
    recipe, sessions = fixture()
    sealed = datetime.fromisoformat(recipe["sealed_holdout"]["start_utc"])
    manifest = experiment_manifest(config, recipe, sessions)
    rows = []
    telemetry = {}
    def simulate(session, partition, strategy, params, scenario, fold):
        before_trial()
        if len(rows) >= config.max_runs:
            raise ValueError("experiment count exhausted")
        begin = perf_counter()
        engine, outcome = _run_reference_slice(session.ticks, [], strategy, engine_mode="stdlib-reference", lab_profile={
            "parameters": params, "features": config.features, "scenario": scenario, "deadline": deadline,
        })
        assert engine == manifest["engine"]
        feature_seconds = outcome.pop("feature_seconds")
        spec = {"session": session.id, "session_sha256": session.ticks[0].source_sha256,
                "partition": partition, "strategy": strategy, "strategy_version": "1",
                "parameters": params, "scenario": scenario, "fold": fold,
                "manifest_sha256": digest(manifest)}
        key = digest(spec)
        rows.append({"id": key, "spec": spec, "outcome": outcome})
        telemetry[key] = {"elapsed_seconds": perf_counter() - begin, "feature_seconds": feature_seconds}
        return rows[-1]

    scores = {digest(params): Decimal(0) for params in config.variations}
    selections = []
    for fold, evaluation in enumerate(sessions[1:], 1):
        train = sessions[:fold]
        validate_fold(train, evaluation, sealed)
        comparisons = []
        for params in config.variations:
            row = simulate(train[-1], "development", "S3", params, "base", fold)
            scores[digest(params)] += Decimal(row["outcome"]["metrics"]["net_pnl_usd"])
            comparisons.append({"parameters": params, "score_usd": str(scores[digest(params)]), "run_id": row["id"]})
        chosen = max(config.variations, key=lambda p: (scores[digest(p)], -p["lookback"], -p["dip_cents"]))
        frozen = {"fold": fold, "training_sessions": [s.id for s in train], "training_end": train[-1].end.isoformat(),
                  "validation_start": evaluation.start.isoformat(), "validation_session": evaluation.id,
                  "selection_scores": comparisons, "frozen_parameters": chosen}
        frozen["selection_sha256"] = digest(frozen)
        selections.append(frozen)
        for scenario in SCENARIOS:
            for strategy in (*BASELINES, "S3"):
                simulate(evaluation, "validation", strategy, chosen if strategy == "S3" else {}, scenario, fold)

    result = {"manifest": manifest, "rows": rows, "folds": selections, "status": "research-only",
              "holdout_runs": 0}
    return result, {"elapsed_seconds": perf_counter() - started, "runs": telemetry,
                    "peak_rss_bytes": peak_memory()}


def execute(database: Path, config: Configuration, *, deadline=None, before_trial=lambda: None):
    config = configuration(asdict(config))
    with localcontext() as ctx:
        ctx.prec = 28
        evidence, timing = build_experiment(config, deadline=deadline, before_trial=before_trial)
    key = digest(evidence["manifest"])
    body = encode(evidence)
    with closing(sqlite3.connect(database)) as db, db:
        db.execute("""CREATE TABLE IF NOT EXISTS strategy_batches (
            id TEXT PRIMARY KEY, payload TEXT NOT NULL, telemetry TEXT NOT NULL, seal TEXT NOT NULL
        )""")
        telemetry = encode(timing)
        db.execute("INSERT OR IGNORE INTO strategy_batches VALUES (?,?,?,?)",
                   (key, body, telemetry, digest([body, telemetry])))
        saved = read_experiment(db, key)
        if encode(saved["evidence"]) != body:
            raise ValueError("repeated research batch differs")
    return key



def cached_experiment(database, config, *, deadline=None, before_trial=lambda: None):
    """Resolve the exact verified batch before spending replay resources."""
    key = digest(experiment_manifest(config, *fixture()))
    if database.exists():
        from azworxquant.v6.terminal_jobs import open_readonly
        with open_readonly(database.parent, database.name) as db:
            exists = db.execute("SELECT 1 FROM strategy_batches WHERE id=?", (key,)).fetchone()
            if exists:
                read_experiment(db, key)
                return key, True
    return execute(database, config, deadline=deadline, before_trial=before_trial), False


def read_experiment(db, key):
    row = db.execute("SELECT payload,telemetry,seal FROM strategy_batches WHERE id=?", (key,)).fetchone()
    if not row or digest(list(row[:2])) != row[2]:
        raise ValueError("strategy batch integrity failure")
    data, timing = map(json.loads, row[:2])
    if (digest(data["manifest"]) != key or data["holdout_runs"] != 0
            or any(r["spec"]["partition"] not in ("development", "validation")
                   or digest(r["spec"]) != r["id"] or r["spec"]["manifest_sha256"] != key for r in data["rows"])):
        raise ValueError("strategy batch manifest mismatch")
    return {"id": key, "evidence": data, "telemetry": timing}
