"""Authenticated session submission, inspection and operator-controlled recovery."""
from contextlib import closing
import json
import sqlite3
from typing import Literal

from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, StrictInt

from azworxquant.v6.orchestrator import SessionConfig, configuration, read_batch, read_trace
from azworxquant.v6.terminal_jobs import JobError, safe_file
from azworxquant.v6.learning import verified_episodes
from azworxquant.v6.terminal_strategy import JobID


class SessionBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    objective: str = SessionConfig.objective
    dataset: Literal["strategy-lab-v1", "strategy-lab-aligned-v2"] = SessionConfig.dataset
    policy: Literal["synthetic-research-v1"] = SessionConfig.policy
    lookbacks: tuple[StrictInt, ...] = SessionConfig.lookbacks
    dip_cents: tuple[StrictInt, ...] = SessionConfig.dip_cents
    enabled_evidence: tuple[str, ...] = SessionConfig.enabled_evidence
    required_evidence: tuple[str, ...] = SessionConfig.required_evidence
    mode: Literal["deterministic", "mock", "configured-mock", "configured-external"] = SessionConfig.mode
    routes: tuple[str, ...] = SessionConfig.routes
    fallback_roles: tuple[str, ...] = SessionConfig.fallback_roles
    provider_request_budget: StrictInt = SessionConfig.provider_request_budget
    max_cycles: StrictInt = SessionConfig.max_cycles
    experiment_budget: StrictInt = SessionConfig.experiment_budget
    request_budget: StrictInt = SessionConfig.request_budget
    token_budget: StrictInt = SessionConfig.token_budget
    cost_budget: StrictInt = SessionConfig.cost_budget
    wall_seconds: StrictInt = SessionConfig.wall_seconds
    memory_mib: StrictInt = SessionConfig.memory_mib
    concurrency: StrictInt = SessionConfig.concurrency
    memory_sessions: tuple[str, ...] = SessionConfig.memory_sessions
    external_authorized: bool = SessionConfig.external_authorized
    paid_authorized: bool = SessionConfig.paid_authorized


class SessionJobSpec(BaseModel):
    kind: Literal["orchestrator"]
    dataset: Literal["strategy-lab-v1", "strategy-lab-aligned-v2"]
    strategy: Literal["S3"]
    engine: Literal["stdlib-reference"]
    session: SessionBody


def mount_orchestrator(app, workspace):
    @app.post("/api/v1/orchestrator", status_code=202)
    def submit(body: SessionBody):
        spec = {"kind": "orchestrator", "dataset": body.dataset, "strategy": "S3",
                "engine": "stdlib-reference", "session": body.model_dump()}
        try:
            job, _ = app.state.jobs.submit(spec)
            return job
        except JobError as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)

    @app.get("/api/v1/orchestrator/{job_id}")
    def trace(job_id: JobID):
        job = app.state.jobs.get(job_id)
        if job is None or job["spec"]["kind"] != "orchestrator":
            return JSONResponse({"error": "job_not_found"}, status_code=404)
        root = workspace / job_id
        checkpoint = root / "orchestrator.sqlite"
        records = []
        memory_limit_enforced = None
        try:
            if root.resolve() != root:
                raise ValueError("unsafe workspace")
            if checkpoint.exists() or checkpoint.is_symlink():
                path = safe_file(root, checkpoint.name)
                with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
                    db.execute("PRAGMA query_only=ON")
                    db.execute("PRAGMA trusted_schema=OFF")
                    if db.execute("SELECT 1 FROM sqlite_master WHERE name='checkpoints'").fetchone():
                        records = read_trace(db, job_id, configuration(job["spec"]["session"]))
            if job["state"] == "completed":
                receipt = json.loads(safe_file(root, "result.json", limit=4096).read_bytes())
                if not records or records[-1]["stage"] != "terminal" or receipt["checkpoint"] != records[-1]["id"]:
                    raise ValueError("session receipt mismatch")
                memory_limit_enforced = receipt["memory_limit_enforced"]
                for row in records:
                    if row["stage"] == "experiment" and row["status"] == "completed":
                        read_batch(root, row["output"]["batch"])
                published = {row["output"]["episode_id"] for row in records
                             if row["stage"] == "reflection" and row["status"] == "completed"}
                if published:
                    memory = safe_file(root, "memory.sqlite")
                    if not published <= {ep["episode_id"] for ep in verified_episodes(memory)}:
                        raise ValueError("published memory is unavailable")
        except (OSError, ValueError, sqlite3.Error, KeyError, TypeError):
            return JSONResponse({"error": "artifact_integrity_failed"}, status_code=409)
        from azworxquant.v6.terminal_broker import accounting_history

        accounting = accounting_history(workspace / "jobs.sqlite", job_id)
        return {"job": job, "trace": records, "memory_limit_enforced": memory_limit_enforced,
                "broker_accounting": accounting}

    @app.post("/api/v1/orchestrator/{job_id}/resume", status_code=202)
    def resume(job_id: JobID):
        try:
            return app.state.jobs.resume(job_id)
        except JobError as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
