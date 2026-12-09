"""Optional, local-only FastAPI research terminal."""

import argparse
from contextlib import asynccontextmanager
from hmac import compare_digest
import json
from pathlib import Path
from secrets import token_urlsafe
import sqlite3
from tempfile import NamedTemporaryFile
from typing import Annotated, Literal
import webbrowser

try:
    from fastapi import FastAPI, Path as ApiPath, Request
    from fastapi.exceptions import RequestValidationError
    from fastapi.responses import JSONResponse, Response
    from pydantic import BaseModel, ConfigDict, Field, JsonValue
except ImportError:
    raise SystemExit("Install requirements-v6-terminal.txt in the optional terminal environment.") from None

from azworxquant.market_data.core import checksum
from azworxquant.v6.dashboard import BUNDLE_SHA256, LICENSE_SHA256
from azworxquant.v6.macro import seed_fixture
from azworxquant.v6.macro_providers import load_profiles
from azworxquant.v6.terminal_evidence import (
    SHA, analytics, council, dataset, forecasts, installed, providers, simulations,
)
from azworxquant.v6.terminal_jobs import Jobs, JobError, controlled_root, safe_file, validate_spec

from azworxquant.v6.terminal_orchestrator import SessionJobSpec, mount_orchestrator
from azworxquant.v6.terminal_strategy import LabJobSpec, load_result, mount_strategy_lab

VERSION = "6.1-m20"
COOKIENAME = "aq_terminal_session"
ASSETS = Path(__file__).with_name("terminal_assets")
IDENTIFIER = Annotated[str, ApiPath(pattern=r"^[a-f0-9]{32}$")]


class Contract(BaseModel):
    model_config = ConfigDict(extra="forbid")


class SessionRequest(Contract):
    token: Annotated[str, Field(min_length=20, max_length=128)]


class Acknowledgment(Contract):
    status: str


class ErrorResponse(Contract):
    error: str


class JobSpec(Contract):
    kind: Literal["backtest", "council", "forecast"]
    dataset: Literal["xauusd-fixture"]
    strategy: Literal["S0", "S1", "S2"]
    engine: Literal["stdlib-reference", "nautilus"]


class JobStatus(Contract):
    id: str
    spec: JobSpec | LabJobSpec | SessionJobSpec
    state: Literal["queued", "running", "completed", "failed", "cancelled"]
    stage: str
    created: str
    started: str | None = None
    ended: str | None = None
    duration: float | None = None
    error: str | None = None
    cancel_requested: bool


class JobEvent(Contract):
    utc: str
    stage: str
    detail: str | None


class JobSubmission(Contract):
    job: JobStatus
    reused: bool


class Evidence(Contract):
    status: Literal["verified", "empty", "unavailable"]
    data: JsonValue


class Health(Contract):
    version: str
    status: str
    engines: dict[str, bool]
    dependencies: dict[str, str | None]
    max_pending: int
    worker_limit: int
    external_inference: bool


def gates():
    # Evaluate each existing gate with no approval, native interpreter or private inputs.
    from tools.mission14_pilot import gates as existing_gates
    return existing_gates(None)


def error(status, code):
    return JSONResponse({"error": code}, status_code=status)


def verified_asset(path, digest, bound):
    if path is None:
        return None
    with path.open("rb") as handle:
        raw = handle.read(bound + 1)
    if len(raw) > bound or checksum(raw) != digest:
        raise ValueError("chart asset checksum mismatch")
    return raw


def create_app(directory, *, port, bootstrap_token, evidence_root=None, analytics_root=None,
               analytics_id=None, provider_config=None, bundle=None, license_path=None, macro_config=None,
               research_mock=None, research_chronos=None, external_authorized=False, paid_authorized=False,
               external_transport=None):
    from azworxquant.v6.terminal_macro import mount_macro

    origin = f"http://127.0.0.1:{port}"
    host = f"127.0.0.1:{port}"
    session = token_urlsafe(32)
    if (bundle is None) != (license_path is None):
        raise ValueError("chart bundle and license must be supplied together")
    charts = verified_asset(bundle, BUNDLE_SHA256, 1024 * 1024)
    license_bytes = verified_asset(license_path, LICENSE_SHA256, 65536)
    evidence_root = controlled_root(evidence_root) if evidence_root else None
    analytics_root = controlled_root(analytics_root) if analytics_root else None
    if bool(analytics_root) != bool(analytics_id) or (analytics_id and not SHA.fullmatch(analytics_id)):
        raise ValueError("analytics root requires a benchmark checksum")
    if provider_config is not None:
        provider_config = Path(provider_config).absolute()
        controlled_root(provider_config.parent)
    workspace = controlled_root(directory)
    workspace.mkdir(mode=0o700, parents=True, exist_ok=True)
    saved_gateway = workspace / "gateway_provider.json"
    if provider_config is None and (saved_gateway.exists() or saved_gateway.is_symlink()):
        provider_config = safe_file(workspace, saved_gateway.name, limit=256 * 1024)
    macro_path = workspace / "macro-fixture.sqlite"
    if macro_path.exists() or macro_path.is_symlink():
        safe_file(workspace, macro_path.name)
    macro_ledger = seed_fixture(macro_path)
    macro_profiles = load_profiles(macro_config) if macro_config else ()

    bls_path = workspace / "macro-bls.sqlite"
    research_sources = {}
    if bls_path.exists() or bls_path.is_symlink():
        from azworxquant.v6.macro_bls import MAX_DATABASE

        research_sources["public_macro"] = safe_file(workspace, bls_path.name, limit=MAX_DATABASE)
    for key, path in (("provider", provider_config), ("mock", research_mock), ("chronos", research_chronos)):
        if path and (key != "provider" or research_mock or external_authorized):
            path = Path(path).absolute()
            research_sources[key] = safe_file(controlled_root(path.parent), path.name, limit=256 * 1024)

    session_secrets = {}
    connected_gateway_url = None
    external_broker = None
    if external_authorized and "provider" in research_sources:
        from azworxquant.v6.terminal_broker import TerminalBroker

        external_broker = TerminalBroker(
            research_sources["provider"], session_secrets,
            paid_authorized=paid_authorized, transport=external_transport,
        )

    @asynccontextmanager
    async def lifespan(app):
        app.state.jobs = Jobs(workspace, research_sources=research_sources, external_broker=external_broker)
        try:
            yield
        finally:
            app.state.jobs.close()

    app = FastAPI(title="AzworxQuant Local Research Terminal", version=VERSION,
                  lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url="/api/v1/openapi.json",
                  responses={400: {"model": ErrorResponse}, 401: {"model": ErrorResponse},
                             403: {"model": ErrorResponse}, 409: {"model": ErrorResponse},
                             422: {"model": ErrorResponse}, 500: {"model": ErrorResponse}})

    @app.middleware("http")
    async def guard(request: Request, call_next):
        nonlocal bootstrap_token
        headers = request.headers
        path = request.url.path
        if (headers.getlist("host") != [host] or request.client is None
                or request.client.host != "127.0.0.1"):
            return error(403, "invalid_host")
        if (headers.get("origin") not in (None, origin) or len(headers.getlist("origin")) > 1
                or headers.get("sec-fetch-site") in ("cross-site", "same-site")):
            return error(403, "origin_rejected")
        if request.method not in ("GET", "HEAD", "POST"):
            return error(405, "method_rejected")
        if request.method == "POST":
            if headers.get("origin") != origin or headers.get("x-aq-local") != "1":
                return error(403, "local_request_required")
            if (headers.get("content-type", "").split(";")[0].lower() != "application/json"
                    or "transfer-encoding" in headers or len(headers.getlist("content-length")) != 1
                    or not headers.get("content-length", "").isdecimal()
                    or len(headers.get("content-length", "")) > 5
                    or int(headers["content-length"]) > 4096):
                return error(400, "invalid_body")
        if path.startswith("/api/") and path != "/api/v1/session":
            if not compare_digest(request.cookies.get(COOKIENAME, "").encode(), session.encode()):
                return error(401, "authentication_required")
        try:
            response = await call_next(request)
        except Exception:
            response = error(500, "operation_failed")
        response.headers["Cache-Control"] = "no-store"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "no-referrer"
        response.headers["X-Frame-Options"] = "DENY"
        response.headers["Cross-Origin-Resource-Policy"] = "same-origin"
        response.headers["Content-Security-Policy"] = (
            "default-src 'none'; script-src 'self'; style-src 'self' 'unsafe-inline'; "
            "img-src 'self' data:; connect-src 'self'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'"
        )
        return response

    @app.exception_handler(RequestValidationError)
    async def invalid(_request, _exc):
        return error(422, "invalid_request")

    @app.post("/api/v1/session", response_model=Acknowledgment)
    async def login(body: SessionRequest):
        nonlocal bootstrap_token
        if bootstrap_token is None or not compare_digest(body.token.encode(), bootstrap_token.encode()):
            return error(401, "invalid_launch_token")
        bootstrap_token = None
        response = JSONResponse({"status": "authenticated"})
        response.set_cookie(COOKIENAME, session, httponly=True, samesite="strict", path="/api/v1", max_age=14400)
        return response

    @app.get("/", include_in_schema=False)
    def index():
        return Response((ASSETS / "index.html").read_bytes(), media_type="text/html")

    @app.get("/assets/terminal.css", include_in_schema=False)
    def stylesheet():
        return Response((ASSETS / "terminal.css").read_bytes(), media_type="text/css")

    @app.get("/assets/terminal.js", include_in_schema=False)
    def script():
        return Response((ASSETS / "terminal.js").read_bytes(), media_type="text/javascript")

    @app.get("/assets/charts.js", include_in_schema=False)
    def chart_script():
        return Response(charts, media_type="text/javascript") if charts is not None else Response(status_code=404)

    @app.get("/assets/charts-license", include_in_schema=False)
    def chart_license():
        return Response(license_bytes, media_type="text/plain") if license_bytes is not None else Response(status_code=404)

    @app.get("/api/v1/health", response_model=Health)
    def health():
        names = ("fastapi", "uvicorn", "nautilus_trader", "polars", "duckdb", "torch")
        deps = {name: installed(name) for name in names}
        return Health(version=VERSION, status="ready", engines={"stdlib-reference": True,
                      "nautilus": deps["nautilus_trader"] == "1.231.0", "verified-charts": charts is not None},
                      dependencies=deps, max_pending=4, worker_limit=1, external_inference=False)

    @app.get("/api/v1/datasets", response_model=Evidence)
    def datasets():
        return Evidence(status="verified", data=[dataset()])

    @app.get("/api/v1/security", response_model=Evidence)
    def security():
        return Evidence(status="verified", data={"gates": gates(), "historical_execution": False,
                        "network_mode": "loopback",
                        "provider_inference": "authorized-external-broker" if external_authorized else "offline-only",
                        "paid_authorized": bool(paid_authorized),
                        "admission_deadline": "2026-12-10T10:08:15.108030+07:00",
                        "dependency_review": "hash-pinned optional terminal packages",
                        "partitions": "only sealed synthetic development evidence"})

    def read_providers():
        path = provider_config or Path(__file__).resolve().parents[2] / "configs" / "ai_gateway.example.json"
        try:
            if provider_config:
                path = safe_file(path.parent.resolve(), path.name, limit=256 * 1024)
            data = providers(path, session_secrets=session_secrets)
            data["terminal_inference"] = (
                "configured-external" if app.state.jobs.external_broker else "offline-only"
            )
            if path == saved_gateway:
                gateway = next(profile for profile in data["profiles"] if profile["id"] == "gateway")
                data["saved_gateway"] = {
                    "base_url": gateway["endpoint"], "model": data["routes"]["MacroAnalyst"][0]["model"],
                }
            return Evidence(status="verified", data=data)
        except (OSError, ValueError, TypeError, KeyError, StopIteration, IndexError):
            return error(409, "provider_configuration_invalid")

    @app.get("/api/v1/providers", response_model=Evidence)
    def provider_settings():
        return read_providers()

    @app.post("/api/v1/providers/validate", response_model=Evidence)
    def validate_provider_settings():
        return read_providers()

    @app.post("/api/v1/providers/secret", response_model=Evidence)
    def set_provider_secret(body: dict):
        provider_id = body.get("provider_id")
        secret = body.get("secret")
        if not isinstance(provider_id, str) or not isinstance(secret, str) or not secret.strip():
            return error(400, "invalid_secret_payload")
        if not external_authorized:
            return error(403, "external_not_authorized")
        session_secrets[provider_id] = secret
        return Evidence(status="verified", data={"provider_id": provider_id, "stored": "session-memory-only"})

    @app.post("/api/v1/providers/test", response_model=Evidence)
    def test_provider_connection(body: dict):
        from azworxquant.v6.terminal_broker import test_gateway_connection

        base_url = body.get("base_url")
        if not isinstance(base_url, str) or not base_url.strip():
            return error(400, "invalid_base_url")
        secret = body.get("secret")
        if not isinstance(secret, str) or not secret.strip():
            secret = (
                session_secrets.get("gateway", "")
                if base_url.strip().rstrip("/") == connected_gateway_url else ""
            )
        model = body.get("model", "")
        if not isinstance(model, str):
            return error(400, "invalid_model")
        res = test_gateway_connection(base_url.strip(), secret, requested_model=model.strip())
        if not res.get("ok"):
            return JSONResponse(status_code=400, content={"status": "error", "error": res.get("error", "unavailable_route"), "message": res.get("message", "Gateway connection failed.")})
        return Evidence(status="verified", data=res)

    @app.post("/api/v1/providers/connect", response_model=Evidence)
    def connect_gateway(body: dict):
        nonlocal provider_config, external_authorized, connected_gateway_url
        from azworxquant.v6.terminal_broker import TerminalBroker, build_gateway_config, test_gateway_connection

        base_url = body.get("base_url")
        if not isinstance(base_url, str) or not base_url.strip():
            return JSONResponse(status_code=400, content={"status": "error", "error": "invalid_base_url", "message": "API Base URL is required."})
        secret = body.get("secret")
        if not isinstance(secret, str) or not secret.strip():
            secret = (
                session_secrets.get("gateway", "")
                if base_url.strip().rstrip("/") == connected_gateway_url else ""
            )
        if not secret:
            return JSONResponse(status_code=400, content={"status": "error", "error": "invalid_secret_payload", "message": "API key is required."})
        tier = body.get("tier", "free")
        if tier not in ("free", "subscription", "paid"):
            return JSONResponse(status_code=400, content={"status": "error", "error": "invalid_tier", "message": "Billing tier must be free, subscription, or paid."})
        from azworxquant.v6.ai_gateway import integer

        if tier == "paid" and not paid_authorized:
            return error(403, "paid_usage_blocked")
        try:
            cost_nano_usd = integer(body.get("cost_nano_usd", 0))
            token_budget = integer(body.get("token_budget", 16384), 256, 100000)
            headroom = integer(body.get("reservation_headroom_tokens", 512), 0, min(16384, token_budget))
            output_ceiling = min(16384, token_budget)
            output = integer(body.get("max_output_tokens", min(1024, output_ceiling)), 1, output_ceiling)
            proposal_output = integer(
                body.get("proposal_max_output_tokens", min(max(2048, output), output_ceiling)),
                output, output_ceiling,
            )
            output_parameter = body.get("output_token_parameter", "max_tokens")
            if output_parameter not in ("max_tokens", "max_completion_tokens"):
                raise ValueError()
            timeout = body.get("timeout_seconds")
            if timeout is not None:
                timeout = integer(timeout, 1, 60)
        except ValueError:
            return error(400, "invalid_gateway_budget")
        model_override = body.get("model", "")
        if not isinstance(model_override, str):
            return error(400, "invalid_model")
        response_models = body.get("response_models", [])
        if not isinstance(response_models, list) or not all(isinstance(item, str) for item in response_models):
            return error(400, "invalid_response_models")
        res = test_gateway_connection(base_url.strip(), secret, requested_model=model_override.strip())
        if not res.get("ok"):
            return JSONResponse(status_code=400, content={"status": "error", "error": res.get("error", "unavailable_route"), "message": res.get("message", "Gateway connection failed.")})
        model = res.get("resolved_model")
        if not model:
            return JSONResponse(status_code=400, content={"status": "error", "error": "unavailable_route", "message": "Gateway did not advertise an automatic routing model; specify a Route / Model override in Advanced Settings."})
        cfg = build_gateway_config(
            base_url.strip(),
            model,
            tier=tier,
            total_token_budget=token_budget,
            max_output_tokens=output,
            proposal_max_output_tokens=proposal_output,
            output_token_parameter=output_parameter,
            reservation_headroom_tokens=headroom,
            timeout_seconds=timeout,
            cost_nano_usd=cost_nano_usd,
            provider_id="gateway",
            response_models=response_models,
        )
        cfg_path = saved_gateway
        with NamedTemporaryFile(mode="w", encoding="utf-8", dir=workspace, delete=False) as temp:
            temp_path = Path(temp.name)
            try:
                json.dump(cfg, temp, indent=2)
                temp.close()
                broker = TerminalBroker(temp_path, session_secrets, paid_authorized=tier == "paid")
                temp_path.replace(cfg_path)
            except (OSError, TypeError, ValueError):
                return error(400, "provider_configuration_invalid")
            finally:
                temp.close()
                temp_path.unlink(missing_ok=True)
        provider_config = cfg_path
        external_authorized = True
        session_secrets["gateway"] = secret
        connected_gateway_url = res["base_url"]
        app.state.provider_config = cfg_path
        app.state.external_authorized = True
        app.state.jobs.research_sources["provider"] = str(cfg_path)
        app.state.jobs.external_broker = broker
        return read_providers()

    @app.get("/api/v1/jobs", response_model=list[JobStatus])
    def jobs():
        return app.state.jobs.list()

    @app.post("/api/v1/jobs", response_model=JobSubmission, status_code=202)
    def submit(body: JobSpec):
        try:
            spec = validate_spec(body.model_dump())
            if spec["engine"] == "nautilus" and installed("nautilus_trader") != "1.231.0":
                return error(409, "engine_unavailable")
            job, reused = app.state.jobs.submit(spec)
            return JobSubmission(job=JobStatus(**job), reused=reused)
        except JobError as exc:
            return error(409, str(exc))

    @app.get("/api/v1/jobs/{job_id}", response_model=JobStatus)
    def job_detail(job_id: IDENTIFIER):
        return app.state.jobs.get(job_id) or error(404, "job_not_found")

    @app.get("/api/v1/jobs/{job_id}/log", response_model=list[JobEvent])
    def job_log(job_id: IDENTIFIER):
        if app.state.jobs.get(job_id) is None:
            return error(404, "job_not_found")
        return app.state.jobs.history(job_id)

    @app.post("/api/v1/jobs/{job_id}/cancel", response_model=JobStatus)
    def cancel(job_id: IDENTIFIER):
        return app.state.jobs.cancel(job_id) or error(404, "job_not_found")

    def roots(job_id=None):
        if job_id:
            row = app.state.jobs.get(job_id)
            if row is None or row["state"] != "completed":
                raise JobError("job_result_unavailable")
            return [workspace / job_id]
        # Recent completed work, with separately configured imported evidence taking precedence.
        recent = [workspace / j["id"] for j in app.state.jobs.list() if j["state"] == "completed" and j["spec"]["kind"] not in ("strategy-lab", "orchestrator")][:16]
        return ([evidence_root] if evidence_root else []) + recent

    def project(section, job_id=None):
        result = []
        try:
            if section == "analytics":
                result = analytics(analytics_root, analytics_id)
                return Evidence(status="verified" if result else "unavailable", data=result)
            for root in roots(job_id):
                if root.resolve() != root:
                    raise ValueError("workspace symlink")
                if section == "forecasts":
                    result.extend(forecasts(root))
                elif section == "simulations":
                    result.extend(simulations(root))
                else:
                    eligible = {s["id"] for s in simulations(root)}
                    experiments, roles = council(root, eligible)
                    result.extend(roles if section == "council" else experiments)
        except JobError:
            return error(409, "job_result_unavailable")
        except (OSError, ValueError, TypeError, KeyError):
            return error(409, "artifact_integrity_failed")
        # Each item is verified above; repeated sealed IDs can come from multiple jobs.
        unique = {item["id"]: item for item in reversed(result)}
        data = list(reversed(list(unique.values())))[:48]
        return Evidence(status="verified" if data else "empty", data=data)

    @app.get("/api/v1/jobs/{job_id}/result", response_model=Evidence)
    def job_result(job_id: IDENTIFIER):
        job = app.state.jobs.get(job_id)
        if job is None:
            return error(404, "job_not_found")
        try:
            if job["spec"]["kind"] == "strategy-lab":
                return Evidence(status="verified", data=load_result(workspace, job))
            if job["spec"]["kind"] == "orchestrator":
                return error(409, "job_result_unavailable")
            section = {"backtest": "simulations", "council": "council", "forecast": "forecasts"}[job["spec"]["kind"]]
            return project(section, job_id)
        except JobError as exc:
            return error(409, str(exc))
        except (OSError, ValueError, TypeError, KeyError, sqlite3.Error):
            return error(409, "artifact_integrity_failed")

    @app.get("/api/v1/evidence/{section}", response_model=Evidence)
    def evidence(section: Literal["analytics", "forecasts", "simulations", "council", "experiments"],
                 job_id: Annotated[str | None, Field(pattern=r"^[a-f0-9]{32}$")] = None):
        try:
            return project(section, job_id)
        except sqlite3.Error:
            return error(409, "artifact_integrity_failed")

    generated_openapi = app.openapi

    def local_openapi():
        schema = generated_openapi()
        schema["components"]["securitySchemes"] = {
            "LocalSession": {"type": "apiKey", "in": "cookie", "name": COOKIENAME}
        }
        schema["security"] = [{"LocalSession": []}]
        schema["paths"]["/api/v1/session"]["post"]["security"] = []
        schema["info"]["description"] = (
            "Loopback-only synthetic research. POST requires exact local Origin, "
            "X-AQ-Local: 1 and JSON. Session accepts a single-use launcher token."
        )
        return schema

    app.openapi = local_openapi
    from azworxquant.v6.terminal_market import mount_market

    mount_market(app, workspace)
    mount_macro(app, macro_ledger, macro_profiles, bls_path)
    @app.get("/api/v1/forecasts/aligned-comparison")
    def aligned_comparison():
        from azworxquant.v6.orchestrator import prepare_market
        from azworxquant.v6.quantitative_benchmark import aligned_forecast_comparison
        from azworxquant.v6.strategy_lab import fixture

        try:
            _, sessions = fixture()
            return aligned_forecast_comparison(prepare_market(sessions[0]), research_sources.get("chronos"))
        except (ValueError, OSError, TypeError, KeyError):
            return error(409, "artifact_integrity_failed")

    mount_strategy_lab(app, workspace, JobSubmission, JobStatus)
    mount_orchestrator(app, workspace)
    return app


def main():
    import uvicorn

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", required=True, type=Path)
    parser.add_argument("--port", type=int, default=8788)
    parser.add_argument("--no-browser", action="store_true")
    parser.add_argument("--evidence-root", type=Path)
    parser.add_argument("--analytics-root", type=Path)
    parser.add_argument("--analytics-id")
    parser.add_argument("--provider-config", type=Path)
    parser.add_argument("--macro-config", type=Path)
    parser.add_argument("--research-mock", type=Path)
    parser.add_argument("--research-chronos", type=Path)
    parser.add_argument("--bundle", type=Path)
    parser.add_argument("--license", type=Path)
    parser.add_argument("--allow-external", action="store_true")
    parser.add_argument("--allow-paid", action="store_true")
    args = parser.parse_args()
    if not 1024 <= args.port <= 65535:
        parser.error("select a local port between 1024 and 65535")
    token = token_urlsafe(32)
    try:
        app = create_app(args.workspace, port=args.port, bootstrap_token=token,
                         evidence_root=args.evidence_root, analytics_root=args.analytics_root,
                         analytics_id=args.analytics_id, provider_config=args.provider_config,
                         bundle=args.bundle, license_path=args.license, macro_config=args.macro_config,
                         research_mock=args.research_mock, research_chronos=args.research_chronos,
                         external_authorized=args.allow_external, paid_authorized=args.allow_paid)
    except (OSError, TypeError, ValueError, sqlite3.Error):
        parser.error("invalid terminal roots, configuration, macro ledger, benchmark identity, or chart assets")
    launch = f"http://127.0.0.1:{args.port}/#{token}"

    class LocalServer(uvicorn.Server):
        async def startup(self, sockets=None):
            await super().startup(sockets)
            if self.started:
                if args.no_browser or not webbrowser.open(launch):
                    print("Open this one-time local URL in your browser:", launch, flush=True)

    server = LocalServer(uvicorn.Config(app, host="127.0.0.1", port=args.port,
                                         proxy_headers=False, access_log=False, workers=1,
                                         timeout_keep_alive=4, limit_concurrency=24))
    server.run()


if __name__ == "__main__":
    main()
