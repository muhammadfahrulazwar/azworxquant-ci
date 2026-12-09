"""A fixed offline task invoked only by the terminal supervisor."""

import base64
from functools import partial
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import sys
import time
from uuid import uuid4

from azworxquant.v6.forecast_lab import run_benchmark
from azworxquant.v6.macro import MacroLedger
from azworxquant.v6.runtime import _atomic_write_derived, build_fixture_ledger, run_research_pipeline
from azworxquant.v6.terminal_jobs import controlled_root, safe_file, validate_spec
from azworxquant.v6.ledger import encode


def deny_network(event, _args):
    if event in {"socket.connect", "socket.getaddrinfo", "socket.sendto"}:
        raise RuntimeError("offline terminal worker")


def broker_transport(root, generation, cycle, deadline):
    from azworxquant.v6.ai_gateway import AttemptError

    req_path = root / f"broker_req_{generation}.json"
    resp_path = root / f"broker_resp_{generation}.json"
    err_path = root / f"broker_err_{generation}.json"

    def exchange(profile, path, _secret, body):
        if time.monotonic() >= deadline:
            raise AttemptError("timeout")
        for p in (resp_path, err_path):
            p.unlink(missing_ok=True)
        request_id = uuid4().hex
        payload = {
            "id": request_id,
            "cycle": cycle,
            "deadline": deadline,
            "provider": profile.id,
            "path": path,
            "body_b64": base64.b64encode(body).decode("ascii") if body is not None else None,
        }
        _atomic_write_derived(req_path, json.dumps(payload, allow_nan=False).encode())
        while time.monotonic() < deadline:
            if (root / "cancel.request").exists():
                raise AttemptError("operator_cancelled")
            if resp_path.exists():
                data = json.loads(safe_file(root, f"broker_resp_{generation}.json", limit=2 * 1024 * 1024).read_bytes())
                resp_path.unlink(missing_ok=True)
                if data.get("id") == request_id:
                    return base64.b64decode(data["body_b64"], validate=True)
            if err_path.exists():
                data = json.loads(safe_file(root, f"broker_err_{generation}.json", limit=16 * 1024).read_bytes())
                err_path.unlink(missing_ok=True)
                if data.get("id") == request_id:
                    raise AttemptError(data.get("error", "provider_unavailable"), metadata=data.get("accounting"))
            time.sleep(0.02)
        raise AttemptError("timeout")

    return exchange


def execute(root):
    spec = validate_spec(json.loads(safe_file(root, "config.json", limit=4096).read_bytes()))

    def stage(value):
        # Windows can temporarily deny replacement while the supervisor reads this status file.
        for attempt in range(6):
            try:
                _atomic_write_derived(root / "stage", value.encode())
                return
            except PermissionError as exc:
                if getattr(exc, "winerror", None) not in (5, 32) or attempt == 5:
                    raise
                time.sleep(0.02)

    result = {}
    if spec["kind"] == "forecast":
        stage("forecasting")
        with closing(sqlite3.connect(root / "forecast.sqlite")) as db:
            result["forecast_id"] = run_benchmark(db)["id"]
    elif spec["kind"] == "orchestrator":
        from azworxquant.v6.orchestrator import configuration, run
        from azworxquant.v6.strategy_lab import limits

        jobs_path = safe_file(root.parent, "jobs.sqlite")
        with closing(sqlite3.connect(jobs_path.as_uri() + "?mode=ro", uri=True)) as db:
            db.execute("PRAGMA trusted_schema=OFF")
            row = db.execute("SELECT spec FROM jobs WHERE id=? AND state='running'", (root.name,)).fetchone()
        if not row or encode(validate_spec(json.loads(row[0]))) != encode(spec):
            raise ValueError("session configuration does not match queued job")
        cfg = configuration(spec["session"])
        result["memory_limit_enforced"] = limits(cfg)
        sources = {key: Path(value) for key in ("provider", "mock", "chronos", "public_macro")
                   if (value := os.environ.get("AQ_RESEARCH_" + key.upper()))}
        if cfg.mode == "configured-external":
            sources["broker_transport"] = partial(broker_transport, root, os.environ["AQ_BROKER_GENERATION"])
            sources["broker_managed"] = True
            sources["external_mock"] = os.environ.get("AQ_BROKER_MOCK") != "0"
        trace = run(root, cfg, stage_changed=stage, cancelled=(root / "cancel.request").exists, sources=sources,
                    supervisor_deadline=float(os.environ["AQ_ORCHESTRATOR_DEADLINE"])
                    if cfg.mode == "configured-external" else None)
        result["checkpoint"] = trace[-1]["id"]
    elif spec["kind"] == "strategy-lab":
        from azworxquant.v6.strategy_critique import critique
        from azworxquant.v6.strategy_lab import configuration, execute as execute_lab, limits

        config = configuration(spec["research"])
        result["memory_limit_enforced"] = limits(config)
        stage("strategy-research")
        database = root / "experiments.sqlite"
        result["batch_id"] = execute_lab(database, config)
        stage("offline-council")
        critique(database, root / "memory.sqlite", result["batch_id"])
    else:
        ledger = root / "simulation.sqlite"
        runs = build_fixture_ledger(ledger, engine_mode=spec["engine"], terminal_development=True)["runs"]
        stage("fixture-verified")
        result["simulations"] = [runs[f"{spec['strategy']}:window-{window}:dev"] for window in ("a", "b")]
        if spec["kind"] == "council":
            stage("offline-council")
            report = run_research_pipeline(
                ledger_path=ledger, registry_path=root / "experiments.sqlite",
                memory_path=root / "memory.sqlite", vault_dir=root / "vault",
                macro_ledger=MacroLedger(safe_file(root.parent, "macro-fixture.sqlite")),
                async_council=True, max_workers=1, cycles=[{"champion_id": runs["S0:window-a:holdout"], "challenger_id": runs["S1:window-a:holdout"],
                         "observation_id": runs["S1:window-a:dev"]}],
            )
            result["council_run_id"] = report["cycles"][0]["council_run_id"]
            result["provider_usage"] = {"attempts": report["provider_usage"]["requests_used"],
                                        "mode": report["cycles"][0]["execution_mode"]}
    stage("verifying-results")
    _atomic_write_derived(root / "result.json", json.dumps(result, allow_nan=False).encode())


if __name__ == "__main__":
    if os.name == "posix":
        import resource
        resource.setrlimit(resource.RLIMIT_AS, (3 * 1024**3, 3 * 1024**3))
        resource.setrlimit(resource.RLIMIT_CPU, (60, 61))
    sys.addaudithook(deny_network)
    execute(controlled_root(Path(sys.argv[1])))
