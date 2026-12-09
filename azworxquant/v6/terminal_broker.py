"""Supervisor-owned policy checks and durable reservations for Council calls."""

from contextlib import closing
from hashlib import sha256
import json
import os
import sqlite3
from time import monotonic, perf_counter
from types import SimpleNamespace
from urllib.parse import urlsplit

from azworxquant.v6.ai_gateway import (
    AttemptError, LOOPBACK_HOSTS, OpenAICompatibleAdapter, http_transport, integer, strict_json,
    reasoning_tokens, reconcile_usage, token_capacity,
)
from azworxquant.v6.research_intelligence import external_profile_binding


class TerminalBroker:
    def __init__(self, config, secrets, *, paid_authorized=False, transport=None):
        self.registry = external_profile_binding(config, paid_authorized=paid_authorized)
        self.secrets = secrets
        self.paid_authorized = paid_authorized
        self.transport = http_transport if transport is None else transport
        self.routes = {
            (route.provider, route.model)
            for chain in self.registry.routes.values() for route in chain
        }
        self.mock = transport is not None or any(
            provider.startswith("mock-") for provider, _ in self.routes
        )
        self.subscription_caps = {}
        for profile in self.registry.providers.values():
            for price in profile.models.values():
                if price.tier == "subscription":
                    key = json.dumps(profile.origin)
                    self.subscription_caps[key] = min(
                        self.subscription_caps.get(key, price.subscription_requests),
                        price.subscription_requests,
                    )

    def __call__(self, provider_id, path, body, *, session_cfg, work, cycle,
                 deadline=None, cancelled=lambda: False):
        if session_cfg.get("mode") != "configured-external" or not session_cfg.get("external_authorized"):
            raise AttemptError("external_not_authorized")
        profile = self.registry.providers.get(provider_id)
        if not profile or not profile.enabled:
            raise AttemptError("provider_not_authorized")
        if path != profile.chat_path or "structured_output" not in profile.capabilities:
            raise AttemptError("capability_not_authorized")
        if profile.models_path:
            raise AttemptError("model_availability_unverified")
        try:
            payload = strict_json(body)
            if not isinstance(payload, dict):
                raise ValueError()
            required = {"model", "messages", profile.output_token_parameter}
            if profile.json_response_format:
                required.add("response_format")
            if set(payload) != required or payload.get("response_format") != (
                {"type": "json_object"} if profile.json_response_format else None
            ):
                raise ValueError()
            model = payload["model"]
            if not isinstance(model, str):
                raise ValueError()
            output = integer(payload[profile.output_token_parameter], 1,
                             profile.proposal_max_output_tokens or profile.max_output_tokens)
            system, user = payload["messages"]
            for msg, role in ((system, "system"), (user, "user")):
                if set(msg) != {"role", "content"} or msg["role"] != role or not isinstance(msg["content"], str):
                    raise ValueError()
            if output > profile.max_output_tokens:
                scope = strict_json(user["content"])
                if (not system["content"].startswith("Research only. Role: ChallengerProposer.")
                        or not isinstance(scope, dict) or "candidate_grid" not in scope):
                    raise ValueError()
        except (ValueError, TypeError, KeyError, RecursionError):
            raise AttemptError("invalid_request_payload") from None
        if (provider_id, model) not in self.routes:
            raise AttemptError("model_not_authorized")
        if output > profile.max_output_tokens and not any(
            route.provider == provider_id and route.model == model
            for route in self.registry.routes["ChallengerProposer"]
        ):
            raise AttemptError("model_not_authorized")
        price = profile.models[model]
        if price.tier == "paid" and not (
            self.registry.mode == "budget-controlled" and self.paid_authorized and session_cfg.get("paid_authorized")
        ):
            raise AttemptError("paid_usage_blocked")
        subscription = None
        if price.tier == "subscription":
            if self.registry.mode == "free-only":
                raise AttemptError("subscription_usage_blocked")
            if profile.is_go:
                # This broker does not fetch or attest current provider allowance.
                raise AttemptError("provider_allowance_unavailable")
            subscription = json.dumps(profile.origin)
        if price.tier == "unknown":
            raise AttemptError("unknown_pricing")

        legacy_usage = work / "broker_usage.json"
        if legacy_usage.exists() or legacy_usage.is_symlink():
            raise AttemptError("broker_legacy_usage")
        estimated, tokens = token_capacity(profile, body, output)
        pending = reconcile_usage(estimated, tokens, price, state="pending")
        secrets = {
            other.id: self.secrets.get(other.id) or os.environ.get(other.api_key_env_var, "")
            for other in self.registry.providers.values()
        }
        secret = secrets[provider_id]
        if not secret or len(secret) > 4096 or any(not 33 <= ord(char) <= 126 for char in secret):
            raise AttemptError("credential_unavailable")
        if any(secret == key and not profile.shares_credentials_with(self.registry.providers[other_id])
               for other_id, key in secrets.items() if other_id != provider_id):
            raise AttemptError("credential_reused_across_providers")

        # Canonical request identity survives supervisor and worker restart.
        fingerprint = sha256(json.dumps([cycle, provider_id, path, payload], sort_keys=True).encode()).hexdigest()
        database = work.parent / "jobs.sqlite"

        def check_active():
            if cancelled():
                raise AttemptError("operator_cancelled")
            if deadline is not None and monotonic() >= deadline:
                raise AttemptError("timeout")

        check_active()
        self.reserve(database, work.name, fingerprint, profile, session_cfg, tokens,
                     pending["reserved_cost_nano_usd"], subscription, estimated=estimated, model=model)
        started = perf_counter()
        accounting = pending
        returned_model = None
        try:
            check_active()
            request_deadline = monotonic() + profile.timeout_seconds
            if deadline is not None:
                request_deadline = min(request_deadline, deadline)
            if self.transport is http_transport:
                raw = http_transport(profile, path, secret, body, deadline=request_deadline)
            else:
                raw = self.transport(profile, path, secret, body)
            if len(raw) > profile.max_response_bytes:
                raise AttemptError("response_too_large")
            if any(key.encode() in raw for key in secrets.values() if len(key) >= 4):
                raise AttemptError("credential_in_response")
            try:
                response = strict_json(raw)
            except (ValueError, TypeError, RecursionError):
                raise AttemptError("response_malformed_json") from None
            if not isinstance(response, dict):
                raise AttemptError("response_invalid_schema")
            try:
                reported = OpenAICompatibleAdapter(profile).usage_tokens(response)
                cost = (integer(response["reported_cost_nano_usd"]) if "reported_cost_nano_usd" in response else None)
                accounting = reconcile_usage(estimated, tokens, price, reported, cost, reasoning_tokens(response))
            except (ValueError, TypeError, KeyError):
                accounting = {**pending, "usage_state": "invalid"}
                raise AttemptError("invalid_usage") from None
            aliases = profile.model_aliases.get(model, ())
            if isinstance(aliases, str):
                aliases = (aliases,)
            identity = response.get("model")
            if identity in (model, *aliases):
                returned_model = identity
            if accounting["usage_state"] == "overage":
                raise AttemptError("provider_usage_overage")
            check_active()
            if monotonic() >= request_deadline:
                raise AttemptError("timeout")
        except AttemptError as exc:
            raise AttemptError(str(exc), metadata=accounting) from None
        finally:
            self.settle(database, work.name, fingerprint, accounting, returned_model,
                        round((perf_counter() - started) * 1000, 3))
        return raw

    def reserve(self, database, job_id, fingerprint, profile, cfg, tokens, cost, subscription, *, estimated, model):
        with closing(sqlite3.connect(database, timeout=3)) as db, db:
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE")
            db.execute("""CREATE TABLE IF NOT EXISTS broker_reservations(
                job_id TEXT, fingerprint TEXT, provider TEXT, subscription TEXT,
                tokens INTEGER NOT NULL, cost INTEGER NOT NULL, overage INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (job_id, fingerprint))""")
            columns = {row[1] for row in db.execute("PRAGMA table_info(broker_reservations)")}
            for key, kind in BROKER_COLUMNS.items():
                if key not in columns:
                    db.execute(f"ALTER TABLE broker_reservations ADD COLUMN {key} {kind}")
            if db.execute("SELECT 1 FROM broker_reservations WHERE job_id=? AND fingerprint=?",
                          (job_id, fingerprint)).fetchone():
                raise AttemptError("broker_duplicate_request")
            if subscription and db.execute(
                "SELECT count(*) FROM broker_reservations WHERE subscription=?", (subscription,)
            ).fetchone()[0] >= self.subscription_caps[subscription]:
                raise AttemptError("subscription_exhausted")
            for provider, limits, request_cap in (
                (None, self.registry.limits, cfg["request_budget"]),
                (profile.id, profile.limits, cfg["provider_request_budget"]),
            ):
                requests, used_tokens, used_cost, overage = db.execute("""
                    SELECT count(*), coalesce(sum(coalesce(charged_tokens,tokens)),0),
                           coalesce(sum(coalesce(charged_nano_usd,cost)),0), max(overage)
                    FROM broker_reservations WHERE job_id=? AND (? IS NULL OR provider=?)
                """, (job_id, provider, provider)).fetchone()
                if overage:
                    raise AttemptError("provider_usage_overage")
                if requests + 1 > min(request_cap, limits.requests):
                    raise AttemptError("provider_request_budget_exhausted" if provider else "request_budget_exhausted")
                if used_tokens + tokens > min(cfg["token_budget"], limits.tokens):
                    raise AttemptError("token_budget_exhausted")
                if used_cost + cost > min(cfg["cost_budget"], limits.spend_nano_usd):
                    raise AttemptError("cost_budget_exhausted")
            db.execute("""INSERT INTO broker_reservations
                          (job_id,fingerprint,provider,subscription,tokens,cost,estimated_tokens,usage_state,requested_model)
                          VALUES (?,?,?,?,?,?,?,?,?)""",
                       (job_id, fingerprint, profile.id, subscription, tokens, cost, estimated, "pending", model))

    @staticmethod
    def settle(database, job_id, fingerprint, accounting, returned_model, latency):
        with closing(sqlite3.connect(database, timeout=3)) as db, db:
            db.execute("PRAGMA synchronous=FULL")
            db.execute("""UPDATE broker_reservations SET
                          overage=?, reported_tokens=?, reasoning_tokens=?, charged_tokens=?,
                          reported_cost_nano_usd=?, charged_nano_usd=?, usage_state=?, returned_model=?, latency_ms=?
                          WHERE job_id=? AND fingerprint=? AND usage_state='pending'""",
                       (int(accounting["usage_state"] in ("invalid", "overage")),
                        *(accounting[key] for key in ("reported_tokens", "reasoning_tokens", "charged_tokens",
                                                     "reported_cost_nano_usd", "charged_nano_usd", "usage_state")),
                        returned_model, latency, job_id, fingerprint))


BROKER_COLUMNS = {
    "estimated_tokens": "INTEGER", "reported_tokens": "INTEGER", "reasoning_tokens": "INTEGER",
    "charged_tokens": "INTEGER", "reported_cost_nano_usd": "INTEGER", "charged_nano_usd": "INTEGER",
    "usage_state": "TEXT", "requested_model": "TEXT", "returned_model": "TEXT", "latency_ms": "REAL",
}


def accounting_history(database, job_id):
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        db.row_factory = sqlite3.Row
        columns = {row[1] for row in db.execute("PRAGMA table_info(broker_reservations)")}
        if not columns:
            return []
        fields = [key if key in columns else f"NULL AS {key}" for key in BROKER_COLUMNS]
        rows = db.execute(f"""SELECT provider,tokens AS reserved_tokens,cost AS reserved_cost_nano_usd,
                            {','.join(fields)} FROM broker_reservations WHERE job_id=? ORDER BY rowid""",
                          (job_id,))
        return [dict(row) for row in rows]


def test_gateway_connection(base_url, api_key, *, requested_model=None, timeout=5):
    """Test an OpenAI-compatible gateway and resolve its supported routing model."""
    try:
        local = urlsplit(base_url).hostname in LOOPBACK_HOSTS
        profile = SimpleNamespace(
            api_base_url=base_url, execution="local" if local else "remote",
            non_loopback_approved=not local, models_path="/models", chat_path=None,
            embedding_path=None, timeout_seconds=timeout, max_response_bytes=2 * 1024 * 1024,
        )
        raw = http_transport(profile, "/models", api_key, None)
        if len(raw) > profile.max_response_bytes:
            raise ValueError("model list exceeds response limit")
        payload = strict_json(raw)
    except AttemptError as exc:
        if str(exc) == "authentication_failed":
            return {"ok": False, "error": "authentication_failed", "status": 401,
                    "message": "Authentication failed: check the gateway API key."}
        if str(exc) == "http_429":
            return {"ok": False, "error": "rate_limited", "status": 429,
                    "message": "Rate limited by gateway: retry later or lower request rate."}
        return {"ok": False, "error": "unavailable_route", "status": None,
                "message": f"Gateway route unavailable ({exc})."}
    except (ValueError, TypeError):
        return {"ok": False, "error": "unavailable_route", "status": None,
                "message": "Gateway URL or model discovery response is invalid."}

    models = [
        item.get("id") for item in (payload.get("data") or [])
        if isinstance(item, dict) and isinstance(item.get("id"), str) and item.get("id")
    ] if isinstance(payload, dict) else []
    if not models:
        return {"ok": False, "error": "unavailable_route", "status": 200,
                "message": "Gateway returned no supported routing models."}
    if requested_model and requested_model not in models:
        return {"ok": False, "error": "unavailable_route", "status": 200,
                "message": "The requested route is missing from the gateway's model list."}
    resolved = None
    if isinstance(payload, dict):
        for key in ("default_model", "auto_model"):
            if isinstance(payload.get(key), str) and payload.get(key) in models:
                resolved = payload[key]
                break
    if resolved is None:
        for candidate in ("auto", "default"):
            if candidate in models:
                resolved = candidate
                break
    return {
        "ok": True,
        "base_url": base_url.rstrip("/"),
        "resolved_model": requested_model or resolved,
        "model_count": len(models),
    }


def build_gateway_config(
    base_url,
    model,
    *,
    tier="free",
    max_output_tokens=1024,
    proposal_max_output_tokens=None,
    output_token_parameter="max_tokens",
    total_token_budget=4096,
    cost_nano_usd=0,
    fixed_nano_usd=0,
    max_nano_usd_per_token=0,
    api_key_env_var="AQ_GATEWAY_API_KEY",
    provider_id="gateway",
    display_name="Configured Gateway",
    response_models=(),
    reservation_headroom_tokens=0,
    timeout_seconds=None,
):
    """Build a Gateway schema v2 config for all Council roles using one gateway."""
    from azworxquant.v6 import orchestrator

    pricing = {"tier": tier}
    if tier == "paid":
        pricing.update({"fixed_nano_usd": fixed_nano_usd, "max_nano_usd_per_token": max_nano_usd_per_token})
    local = urlsplit(base_url).hostname in LOOPBACK_HOSTS
    if timeout_seconds is None:
        timeout_seconds = 60 if local else 10
    timeout_seconds = integer(timeout_seconds, 1, 60)
    max_output_tokens = integer(max_output_tokens, 1, min(16384, total_token_budget))
    if proposal_max_output_tokens is not None:
        integer(proposal_max_output_tokens, max_output_tokens, min(16384, total_token_budget))
    if output_token_parameter not in ("max_tokens", "max_completion_tokens"):
        raise ValueError("invalid output token parameter")
    aliases = list(response_models)
    model_aliases = {model: aliases[0] if len(aliases) == 1 else aliases} if aliases else {}
    return {
        "schema_version": 2,
        "mode": "free-only" if tier == "free" else "budget-controlled",
        "limits": {"requests": 7, "tokens": total_token_budget, "spend_nano_usd": cost_nano_usd},
        "providers": [
            {
                "id": provider_id,
                "display_name": display_name,
                "enabled": True,
                "protocol": "openai-compatible",
                "capabilities": ["chat", "structured_output"],
                "json_response_format": True,
                "timeout_seconds": timeout_seconds,
                "max_output_tokens": max_output_tokens,
                "proposal_max_output_tokens": proposal_max_output_tokens,
                "output_token_parameter": output_token_parameter,
                "reservation_headroom_tokens": reservation_headroom_tokens,
                "max_context_tokens": total_token_budget,
                "api_base_url": base_url.rstrip("/"),
                "api_key_env_var": api_key_env_var,
                "default_model": model,
                "non_loopback_approved": not local,
                "execution": "local" if local else "remote",
                "model_aliases": model_aliases,
                "limits": {"requests": 7, "tokens": total_token_budget, "spend_nano_usd": cost_nano_usd},
                "models": {model: pricing},
            }
        ],
        "routes": {
            role: [{"provider": provider_id, "model": model}]
            for role in orchestrator.ROLES
        },
    }
