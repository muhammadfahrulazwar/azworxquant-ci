"""Authenticated API contracts for the bounded strategy workflow."""
import json
import re
import sqlite3
from typing import Annotated, Literal

from fastapi import Path
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, JsonValue, StrictInt

from azworxquant.v6.strategy_critique import verified_review
from azworxquant.v6.quantitative_benchmark import strategy_comparison
from azworxquant.v6.strategy_features import registry
from azworxquant.v6.strategy_lab import DEFAULT_CONFIG, read_experiment
from azworxquant.v6.terminal_jobs import JobError, open_readonly, safe_file

JobID = Annotated[str, Path(pattern=r"^[a-f0-9]{32}$")]


class ResearchConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    lookbacks: Annotated[list[StrictInt], Field(min_length=1, max_length=3)]
    dip_cents: Annotated[list[StrictInt], Field(min_length=1, max_length=3)]
    features: Annotated[list[Literal["range_mean", "return_1", "spread"]], Field(max_length=3)]
    max_runs: Annotated[StrictInt, Field(ge=1, le=96)] = 96
    wall_seconds: Annotated[StrictInt, Field(ge=1, le=30)] = 20
    memory_mib: Annotated[StrictInt, Field(ge=128, le=512)] = 256
    concurrency: Annotated[StrictInt, Field(ge=1, le=1)] = 1


class LabJobSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")
    kind: Literal["strategy-lab"]
    dataset: Literal["strategy-lab-v1"]
    strategy: Literal["S3"]
    engine: Literal["stdlib-reference"]
    research: ResearchConfig


class ResearchRegistry(BaseModel):
    strategies: list[dict[str, JsonValue]]
    features: list[dict[str, JsonValue]]
    optional_features: list[str]
    defaults: ResearchConfig


class EquityPoint(BaseModel):
    utc: str
    equity: str
    drawdown: str


class TrialSpec(BaseModel):
    session: str
    session_sha256: str
    partition: Literal["development", "validation"]
    strategy: Literal["S0", "S1", "S2", "S3"]
    strategy_version: str
    parameters: dict[str, int]
    scenario: str
    fold: int
    manifest_sha256: str


class TrialOutcome(BaseModel):
    metrics: dict[str, JsonValue]
    assumptions: dict[str, JsonValue]
    equity: list[EquityPoint]
    fills: list[dict[str, JsonValue]]
    missing_features: dict[str, int]
    latest_features: dict[str, JsonValue] | None


class Trial(BaseModel):
    id: str
    spec: TrialSpec
    outcome: TrialOutcome


class ResearchEvidence(BaseModel):
    manifest: dict[str, JsonValue]
    rows: list[Trial]
    folds: list[dict[str, JsonValue]]
    status: Literal["research-only"]
    holdout_runs: Literal[0]


class ResearchResult(BaseModel):
    id: str
    evidence: ResearchEvidence
    telemetry: dict[str, JsonValue]
    review: dict[str, JsonValue]
    quantitative: dict[str, JsonValue]
    memory_limit_enforced: bool


def load_result(workspace, job):
    if job is None or job["state"] != "completed" or job["spec"]["kind"] != "strategy-lab":
        raise JobError("job_result_unavailable")
    root = workspace / job["id"]
    if root.resolve() != root:
        raise ValueError("workspace symlink")
    receipt = json.loads(safe_file(root, "result.json", limit=4096).read_text())
    if not re.fullmatch(r"[a-f0-9]{64}", receipt.get("batch_id", "")):
        raise ValueError("invalid research batch reference")
    with open_readonly(root, "experiments.sqlite") as db:
        batch = read_experiment(db, receipt["batch_id"])
    from azworxquant.v6.strategy_lab import configuration
    if configuration(job["spec"]["research"]) != configuration(batch["evidence"]["manifest"]["configuration"]):
        raise ValueError("research job does not match the batch")
    memory = safe_file(root, "memory.sqlite")
    return {**batch, "review": verified_review(batch, memory), "quantitative": strategy_comparison(batch),
            "memory_limit_enforced": receipt["memory_limit_enforced"]}


def mount_strategy_lab(app, workspace, job_submission, job_status):
    @app.get("/api/v1/strategy-lab", response_model=ResearchRegistry)
    def available_strategies():
        return {**registry(), "defaults": DEFAULT_CONFIG}

    @app.post("/api/v1/strategy-lab/jobs", response_model=job_submission, status_code=202)
    def launch(body: ResearchConfig):
        spec = {"kind": "strategy-lab", "dataset": "strategy-lab-v1", "strategy": "S3",
                "engine": "stdlib-reference", "research": body.model_dump()}
        try:
            job, reused = app.state.jobs.submit(spec)
            return job_submission(job=job_status(**job), reused=reused)
        except JobError as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)

    @app.get("/api/v1/strategy-lab/jobs/{job_id}", response_model=ResearchResult)
    def result(job_id: JobID):
        try:
            return load_result(workspace, app.state.jobs.get(job_id))
        except JobError as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        except (OSError, ValueError, TypeError, KeyError, sqlite3.Error):
            return JSONResponse({"error": "artifact_integrity_failed"}, status_code=409)
