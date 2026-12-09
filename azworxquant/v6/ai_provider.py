"""Provider-neutral AI adapter with strict fail-closed security, budget, and fallback controls."""

from dataclasses import dataclass, field
import ipaddress
import json
import math
import os
from pathlib import Path
import re
import threading
from types import MappingProxyType, SimpleNamespace
import urllib.error
import urllib.parse
import urllib.request

from azworxquant.v6.learning import OfflineRuleCouncilProvider, validate_council_opinion

SUPPORTED_PROVIDERS = frozenset({
    "9router",
    "openrouter",
    "openai-compatible",
    "local-inference",
    "offline-deterministic",
})
LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})
APPROVED_SYNTHETIC_FIXTURE_HASHES = frozenset({
    "38f995701906226b7ce8ae9872f62787797324473f53ba908c99ebaf671160fc",  # CRLF (Windows checkout)
    "d84d6739002f58b4a38473b7f02a6d2853a935ed5148422d0a71e79d9aa37f80",  # LF (Linux checkout)
})


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise ValueError(f"untrusted HTTP redirect blocked ({code})")


@dataclass(frozen=True)
class AIProviderConfig:
    provider_name: str = "9router"
    api_base_url: str = "http://localhost:20128/v1"
    default_model: str = ""
    allowed_models: list[str] = field(default_factory=list)
    free_models: list[str] = field(default_factory=list)
    role_models: dict[str, str] = field(default_factory=dict)
    max_context_tokens: int = 2048
    max_output_tokens: int = 256
    max_total_tokens: int = 16384
    max_response_bytes: int = 65536
    request_budget: int = 20
    timeout_seconds: float = 10.0
    max_retries: int = 1
    fallback_policy: str = "deterministic"
    external_inference_enabled: bool = False
    paid_usage_permitted: bool = False
    non_loopback_approved: bool = False
    authorized_synthetic_only: bool = True
    use_json_response_format: bool = False
    api_key_env_var: str = "AZWORX_AI_API_KEY"

    def __post_init__(self) -> None:
        if self.provider_name not in SUPPORTED_PROVIDERS:
            raise ValueError(f"unsupported provider: {self.provider_name}")
        if (
            self.max_context_tokens <= 0
            or self.max_output_tokens <= 0
            or self.max_total_tokens <= 0
            or self.max_response_bytes <= 0
        ):
            raise ValueError("token and response limits must be positive")
        if self.request_budget < 0 or self.timeout_seconds <= 0 or not (0 <= self.max_retries <= 3):
            raise ValueError("invalid budget, timeout, or retry configuration")
        if self.authorized_synthetic_only is not True:
            raise ValueError("authorized_synthetic_only cannot be disabled")
        if (not isinstance(self.timeout_seconds, (int, float)) or not math.isfinite(self.timeout_seconds)
                or self.timeout_seconds > 120):
            raise ValueError("invalid timeout")
        for flag in (self.external_inference_enabled, self.paid_usage_permitted,
                     self.non_loopback_approved, self.use_json_response_format):
            if type(flag) is not bool:
                raise ValueError("expected boolean provider flag")
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,79}", self.api_key_env_var):
            raise ValueError("invalid credential environment reference")
        object.__setattr__(self, "allowed_models", tuple(self.allowed_models))
        object.__setattr__(self, "free_models", tuple(self.free_models))
        object.__setattr__(self, "role_models", MappingProxyType(dict(self.role_models)))
        validate_endpoint_url(self.api_base_url, non_loopback_approved=self.non_loopback_approved)

    def resolved_model(self, role: str) -> str:
        return self.role_models.get(role) or self.default_model

    def model_cost_tier(self, model: str) -> str:
        return "free" if model in self.free_models else "paid_or_unknown"

    def public_summary(self) -> dict:
        """Return sanitized config safe for logs and static dashboard HTML (never includes secrets)."""
        return {
            "provider_name": self.provider_name,
            "api_base_url": self.api_base_url,
            "default_model": self.default_model or "(unset)",
            "allowed_models": list(self.allowed_models),
            "free_models": list(self.free_models),
            "role_models": {k: (v or self.default_model or "(unset)") for k, v in self.role_models.items()},
            "max_context_tokens": self.max_context_tokens,
            "max_output_tokens": self.max_output_tokens,
            "max_total_tokens": self.max_total_tokens,
            "max_response_bytes": self.max_response_bytes,
            "request_budget": self.request_budget,
            "timeout_seconds": self.timeout_seconds,
            "fallback_policy": self.fallback_policy,
            "external_inference_enabled": self.external_inference_enabled,
            "paid_usage_permitted": self.paid_usage_permitted,
            "non_loopback_approved": self.non_loopback_approved,
            "authorized_synthetic_only": self.authorized_synthetic_only,
            "api_key_configured": bool(os.environ.get(self.api_key_env_var, "").strip()),
        }


def validate_endpoint_url(url: str, *, non_loopback_approved: bool = False) -> urllib.parse.ParseResult:
    if (not isinstance(url, str) or len(url) > 512 or not url.isascii()
            or any(ord(c) <= 32 or c in "?#@%\\;" for c in url)):
        raise ValueError("invalid API base URL")
    parsed = urllib.parse.urlparse(url)
    if (parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.port == 0
            or (parsed.path and not re.fullmatch(r"(?:/[A-Za-z0-9_-]+)*/?", parsed.path))):
        raise ValueError("invalid API base URL")
    if parsed.hostname not in LOOPBACK_HOSTS:
        if not non_loopback_approved or parsed.scheme != "https":
            raise ValueError("remote endpoint requires explicit HTTPS approval")
        try:
            address = ipaddress.ip_address(parsed.hostname)
        except ValueError:
            if not re.fullmatch(r"(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}", parsed.hostname):
                raise ValueError("invalid remote hostname") from None
        else:
            if not address.is_global or address.is_multicast:
                raise ValueError("non-public remote IP")
    return parsed


def load_ai_config(path: Path) -> AIProviderConfig:
    data = json.loads(path.read_text(encoding="utf-8"))
    return AIProviderConfig(**data)


def redact_secret(text: str, secret: str | None) -> str:
    if secret:
        return text.replace(secret, "[REDACTED]")
    return text


def sanitize_context(
    context: dict,
    *,
    role: str | None = None,
    authorized_synthetic_only: bool = True,
    approved_hashes: frozenset[str] = APPROVED_SYNTHETIC_FIXTURE_HASHES,
) -> dict:
    """Require explicit synthetic provenance & approved hash; provide role-specific dev evidence only."""
    if authorized_synthetic_only is not True:
        raise ValueError("authorized_synthetic_only cannot be disabled")
    rec = context.get("record", {})
    obs = rec.get("observe", {})
    dev_ev = context.get("dev_evidence") or rec.get("dev_evidence", {})
    dataset_sha = str(context.get("dataset", ""))
    is_explicitly_authorized = (
        context.get("synthetic_authorized") is True
        and context.get("provenance_source") == "approved-synthetic-fixture"
        and dataset_sha in approved_hashes
    )
    if not is_explicitly_authorized:
        raise ValueError("missing explicit approved synthetic provenance for external AI")
    prior = context.get("prior_episodes", [])
    target_role = role or context.get("role")
    base: dict = {
        "strategy": context.get("strategy"),
        "dataset": dataset_sha,
        "prior_episode_count": len(prior),
        "dev_partition": dev_ev.get("partition", "development"),
        "holdout_excluded": True,
    }
    if target_role:
        base["role"] = target_role

    if target_role == "MacroAnalyst":
        base.update({
            "dev_split": dev_ev.get("split"),
            "bars_count": dev_ev.get("bars_count", 0),
            "price_range": dev_ev.get("price_range", {}),
            "structures_count": obs.get("structures", 0),
        })
    elif target_role == "StructureAnalyst":
        base.update({
            "structures_count": obs.get("structures", 0),
            "structure_summary": dev_ev.get("structure_summary", {}),
            "bars_count": dev_ev.get("bars_count", 0),
        })
    elif target_role == "PredictionAnalyst":
        base.update({
            "prediction": obs.get("prediction", {}),
            "bars_count": dev_ev.get("bars_count", 0),
        })
    elif target_role == "RiskReviewer":
        dev_metrics = dev_ev.get("dev_metrics", {})
        base.update({
            "dev_rejections": dev_metrics.get("rejections", rec.get("risk", {}).get("rejections", 0)),
            "orders_denied_count": dev_ev.get("orders_denied_count", 0),
            "dev_drawdown_usd": dev_metrics.get("drawdown_usd"),
            "limits_mutable": False,
        })
    elif target_role == "ChallengerProposer":
        dev_metrics = dev_ev.get("dev_metrics", {})
        base.update({
            "dev_closed_trades": dev_metrics.get("closed_trades", 0),
            "dev_net_pnl_usd": dev_metrics.get("net_pnl_usd"),
            "fills_count": dev_ev.get("fills_count", 0),
        })
    elif target_role == "Evaluator":
        base.update({
            "evaluator": rec.get("evaluator"),
            "evaluator_status": rec.get("propose", {}).get("status"),
            "validation_reason": rec.get("validate", {}).get("reason"),
            "active_strategy_changed": False,
        })
    elif target_role == "ReflectionArchivist":
        reflect = rec.get("reflect", {})
        base.update({
            "lesson": reflect.get("lesson"),
            "contradiction": reflect.get("contradiction"),
        })
    else:
        base.update({
            "structures_count": obs.get("structures", 0),
            "prediction": obs.get("prediction", {}),
        })
    return base


class UniversalAIProvider:
    """OpenAI-compatible & gateway-neutral council provider with fail-closed policy enforcement."""

    def __init__(self, config: AIProviderConfig | None = None, *, opener=None) -> None:
        self.config = config or AIProviderConfig()
        self.provider_id = f"universal:{self.config.provider_name}"
        self._secret = os.environ.get(self.config.api_key_env_var, "").strip()
        self._fallback = OfflineRuleCouncilProvider()
        self._opener = opener
        self._lock = threading.Lock()
        self.requests_used = 0
        self.tokens_reserved = 0
        self.tokens_reported = 0
        self.tokens_used = 0
        self.last_response_metadata: dict | None = None
        self.role_response_metadata: dict[str, dict] = {}
        self.errors: list[dict] = []

    def _api_key(self) -> str:
        return self._secret

    def _http_json(self, path: str, *, method: str = "GET", body: dict | None = None) -> dict:
        parsed = validate_endpoint_url(
            self.config.api_base_url, non_loopback_approved=self.config.non_loopback_approved
        )
        if parsed.hostname == "opencode.ai" and parsed.path.startswith("/inference/go") and method == "POST":
            raise ValueError("coding_agent_provider_not_supported")
        url = self.config.api_base_url.rstrip("/") + path
        headers = {"Accept": "application/json"}
        secret = self._api_key()
        if secret:
            headers["Authorization"] = f"Bearer {secret}"
        data = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(body).encode("utf-8")
        if self._opener is None:
            from azworxquant.v6.ai_gateway import AttemptError, http_transport

            profile = SimpleNamespace(
                api_base_url=self.config.api_base_url,
                execution="local" if parsed.hostname in LOOPBACK_HOSTS else "remote",
                non_loopback_approved=self.config.non_loopback_approved,
                timeout_seconds=self.config.timeout_seconds, max_response_bytes=self.config.max_response_bytes,
                chat_path="/chat/completions", models_path="/models", embedding_path=None,
            )
            try:
                raw = http_transport(profile, path, secret, data)
            except AttemptError as exc:
                reason = str(exc)
                if reason == "timeout":
                    raise TimeoutError("timeout") from None
                if reason == "authentication_failed":
                    raise RuntimeError("auth_error") from None
                raise RuntimeError(reason) from None
            if len(raw) > self.config.max_response_bytes:
                raise ValueError("response_too_large")
            return json.loads(redact_secret(raw.decode("utf-8"), secret))

        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with self._opener.open(req, timeout=self.config.timeout_seconds) as resp:
                raw = resp.read(self.config.max_response_bytes + 1)
                if len(raw) > self.config.max_response_bytes:
                    raise ValueError("response_too_large")
                return json.loads(redact_secret(raw.decode("utf-8"), secret))
        except urllib.error.HTTPError as exc:
            msg = redact_secret(str(exc), secret)
            if exc.code in (401, 403):
                raise RuntimeError(f"auth_error:{exc.code}:{msg}") from exc
            if exc.code == 429:
                raise RuntimeError(f"rate_limit:{exc.code}:{msg}") from exc
            raise RuntimeError(f"http_error:{exc.code}:{msg}") from exc
        except TimeoutError as exc:
            raise TimeoutError("timeout") from exc
        except urllib.error.URLError as exc:
            reason = redact_secret(str(exc.reason), secret)
            if "timed out" in reason.lower():
                raise TimeoutError("timeout") from exc
            raise ConnectionError(f"unreachable:{reason}") from exc

    def discover_models(self) -> dict:
        """Discover models from /models without spending inference budget."""
        try:
            payload = self._http_json("/models")
            models = [m["id"] for m in payload.get("data", []) if isinstance(m, dict) and "id" in m]
            return {"ok": True, "models": models, "error": None}
        except Exception as exc:
            err = redact_secret(str(exc), self._api_key())
            self.errors.append({"stage": "discover_models", "error": err})
            return {"ok": False, "models": [], "error": err}

    def health_check(self) -> dict:
        disc = self.discover_models()
        return {
            "provider": self.config.provider_name,
            "api_base_url": self.config.api_base_url,
            "reachable": disc["ok"],
            "models_count": len(disc["models"]),
            "error": disc["error"],
        }

    def _authorize_inference(self, model: str) -> str | None:
        if self.config.provider_name == "offline-deterministic" or not self.config.external_inference_enabled:
            return "external_inference_disabled"
        if not model:
            return "model_unset"
        if not self.config.allowed_models or model not in self.config.allowed_models:
            return "model_not_allowlisted"
        if self.config.model_cost_tier(model) != "free":
            return "paid_or_unknown_model_blocked"
        if self.requests_used >= self.config.request_budget:
            return "budget_exhausted"
        if self.tokens_used + self.config.max_output_tokens > self.config.max_total_tokens:
            return "token_budget_exhausted"
        return None

    def synthesize(self, role: str, context: dict) -> dict:
        """Execute bounded AI inference if fail-closed checks pass, else fall back deterministically."""
        model = self.config.resolved_model(role)
        with self._lock:
            block_reason = self._authorize_inference(model)
            if block_reason is not None and block_reason not in ("external_inference_disabled", "model_unset"):
                self.errors.append({"role": role, "classification": block_reason})
        if block_reason is not None:
            return self._fallback_opinion(role, context, block_reason)

        try:
            sanitized = sanitize_context(
                context, role=role, authorized_synthetic_only=self.config.authorized_synthetic_only
            )
        except ValueError as exc:
            with self._lock:
                self.errors.append({"role": role, "classification": "private_evidence_blocked"})
            return self._fallback_opinion(role, context, str(exc))

        system_prompt = (
            f"You are {role} in an offline-first quantitative research council. "
            "Reply ONLY with valid JSON containing keys: summary (string, at most 30 words) and limits_mutable (false)."
        )
        user_content = json.dumps(sanitized)[: self.config.max_context_tokens]
        # Byte length is a guaranteed upper bound on token count (at least 1 byte per token)
        est_input_tokens = len(system_prompt.encode("utf-8")) + len(user_content.encode("utf-8"))
        reserved_tokens = est_input_tokens + self.config.max_output_tokens
        if est_input_tokens > self.config.max_context_tokens:
            with self._lock:
                self.errors.append({"role": role, "classification": "context_limit_exceeded"})
            return self._fallback_opinion(role, context, "context_limit_exceeded")

        payload: dict = {
            "model": model,
            "max_tokens": self.config.max_output_tokens,
            "temperature": 0,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_content},
            ],
        }
        if self.config.use_json_response_format:
            payload["response_format"] = {"type": "json_object"}

        import time

        allowed_prior_ids = {p["episode_id"] for p in context.get("prior_episodes", [])}
        last_err = "unknown"
        for _attempt in range(self.config.max_retries + 1):
            with self._lock:
                if self.requests_used >= self.config.request_budget:
                    last_err = "budget_exhausted"
                    break
                if self.tokens_used + reserved_tokens > self.config.max_total_tokens:
                    last_err = "token_budget_exhausted"
                    break
                self.requests_used += 1
                self.tokens_reserved += reserved_tokens
                self.tokens_used += reserved_tokens
            t0 = time.perf_counter()
            try:
                resp = self._http_json("/chat/completions", method="POST", body=payload)
                latency_ms = round((time.perf_counter() - t0) * 1000.0, 3)
                usage = resp.get("usage", {})
                reported_tokens = usage.get("total_tokens")
                if reported_tokens is not None and (
                    type(reported_tokens) is not int or not 0 <= reported_tokens <= 10**8
                ):
                    raise ValueError("invalid_usage")
                choice = (resp.get("choices") or [{}])[0]
                comp_details = usage.get("completion_tokens_details") or {}
                meta = {
                    "role": role,
                    "requested_model": model,
                    "returned_model": resp.get("model"),
                    "finish_reason": choice.get("finish_reason"),
                    "latency_ms": latency_ms,
                    "prompt_tokens": usage.get("prompt_tokens"),
                    "completion_tokens": usage.get("completion_tokens"),
                    "reasoning_tokens": comp_details.get("reasoning_tokens", usage.get("reasoning_tokens")),
                    "total_tokens": reported_tokens,
                }
                with self._lock:
                    if type(reported_tokens) is int and 0 <= reported_tokens <= 10**8:
                        self.tokens_reported += reported_tokens
                        if reported_tokens > reserved_tokens:
                            self.tokens_used += reported_tokens - reserved_tokens
                    self.last_response_metadata = dict(meta)
                    self.role_response_metadata[role] = dict(meta)
                content = choice["message"]["content"]
                parsed = json.loads(content)
                cited = parsed.get("cited_episode_ids", [])
                if not isinstance(cited, list) or any(c not in allowed_prior_ids for c in cited):
                    raise ValueError("unverified_episode_reference")
                opinion = {
                    "role": role,
                    "provider": f"{self.provider_id}:{model}",
                    "requested_model": model,
                    "returned_model": resp.get("model"),
                    "latency_ms": latency_ms,
                    "execution_mode": "external-ai",
                    "summary": redact_secret(str(parsed["summary"]), self._api_key()),
                    "prior_episode_count": len(allowed_prior_ids),
                    "limits_mutable": parsed["limits_mutable"],
                }
                return validate_council_opinion(opinion)
            except TimeoutError:
                last_err = "timeout"
            except (KeyError, IndexError, TypeError, json.JSONDecodeError, ValueError) as exc:
                last_err = f"invalid_response:{redact_secret(str(exc), self._api_key())}"
            except Exception as exc:
                last_err = redact_secret(str(exc), self._api_key())
                if last_err.startswith("auth_error"):
                    break

        with self._lock:
            self.errors.append({"role": role, "classification": last_err})
        return self._fallback_opinion(role, context, last_err)

    def _fallback_opinion(self, role: str, context: dict, reason: str) -> dict:
        if self.config.fallback_policy != "deterministic":
            raise RuntimeError(f"AI inference failed ({reason}) and fallback disabled")
        opinion = self._fallback.synthesize(role, context)
        opinion["execution_mode"] = "deterministic-fallback"
        opinion["fallback_reason"] = reason
        return opinion

    def usage_report(self) -> dict:
        with self._lock:
            return {
                "provider": self.config.provider_name,
                "requests_used": self.requests_used,
                "budget_remaining": max(0, self.config.request_budget - self.requests_used),
                "tokens_reserved": self.tokens_reserved,
                "tokens_reported": self.tokens_reported,
                "tokens_used": self.tokens_used,
                "token_budget_remaining": max(0, self.config.max_total_tokens - self.tokens_used),
                "last_response_metadata": dict(self.last_response_metadata) if self.last_response_metadata else None,
                "role_response_metadata": {k: dict(v) for k, v in self.role_response_metadata.items()},
                "errors": list(self.errors),
            }
