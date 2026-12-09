"""Versioned, synthetic-only research gateway and OpenAI-compatible adapter."""

from collections.abc import Mapping
from concurrent.futures import Future
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal
import http.client
import ipaddress
import json
import math
import os
from pathlib import Path
import re
import socket
import threading
from time import monotonic, perf_counter
from types import MappingProxyType, SimpleNamespace
from typing import Protocol
from urllib.parse import urlsplit

from azworxquant.v6.ai_provider import APPROVED_SYNTHETIC_FIXTURE_HASHES, LOOPBACK_HOSTS
from azworxquant.v6.forecast_data import ForecastRequest, validate_values
from azworxquant.v6.learning import OfflineRuleCouncilProvider
from azworxquant.v6.proposal_contract import ProposalViolation, proposal_prompt, validate_selection

ROLES = (
    "MacroAnalyst", "StructureAnalyst", "PredictionAnalyst", "RiskReviewer",
    "ChallengerProposer", "Evaluator", "ReflectionArchivist",
)
CAPABILITIES = frozenset({"chat", "structured_output", "embedding", "decision", "forecast"})
MODES = ("offline", "free-only", "subscription-allowed", "budget-controlled")
GO_USAGE_PATH = "/inference/go/v1/usage"
SYSTEM_ONE_ORIGIN = "https://opencode.ai/inference/go/systemone/v1"
SYSTEM_ONE_MODELS = {"jev-1.14": "jev-1.14.0"}
DECISIONS = ("needs_review", "abstain")
TIERS = ("free", "subscription", "paid", "unknown")
IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:/@-]{0,127}")
PATH = re.compile(r"(?:/[A-Za-z0-9_-]+)+")
TRANSIENT = frozenset({"timeout", "unreachable", "http_502", "http_503", "http_504"})
ATTEMPT_FAILURE = re.compile(
    r"http_[1-5][0-9]{2}|timeout|operator_cancelled|unreachable|redirect_blocked|authentication_failed|"
    r"network_destination_blocked|response_too_large|credential_in_response|"
    r"provider_unavailable|broker_duplicate_request|invalid_broker_request|broker_legacy_usage|"
    r"(?:provider_)?request_budget_exhausted|token_budget_exhausted|cost_budget_exhausted|"
    r"subscription_exhausted|subscription_usage_blocked|provider_usage_overage|"
    r"provider_allowance_unavailable|invalid_usage|invalid_response|invalid_request_payload|"
    r"response_truncated|response_missing_content|response_malformed_json|response_invalid_schema|"
    r"response_unexpected_model|response_unsupported_finish_reason|"
    r"external_not_authorized|provider_not_authorized|capability_not_authorized|model_not_authorized|"
    r"model_availability_unverified|paid_usage_blocked|unknown_pricing|context_limit_exceeded|"
    r"credential_unavailable|credential_reused_across_providers"
)



def strict_json(value):
    def pairs(items):
        result = dict(items)
        if len(result) != len(items):
            raise ValueError("duplicate JSON fields")
        return result

    def invalid(_):
        raise ValueError("invalid JSON number")

    return json.loads(value, object_pairs_hook=pairs, parse_constant=invalid)


def identifier(value):
    if not isinstance(value, str) or not IDENTIFIER.fullmatch(value):
        raise ValueError("invalid identifier")
    return value


def integer(value, minimum=0, maximum=10**12):
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError("integer outside supported limits")
    return value


def boolean(value):
    if type(value) is not bool:
        raise ValueError("expected boolean")
    return value


def fields(obj, required, optional=()):
    if not isinstance(obj, dict) or not set(required) <= obj.keys() <= set(required) | set(optional):
        raise ValueError("missing or unsupported configuration fields")


def endpoint(value, local, remote_approved):
    if (not isinstance(value, str) or len(value) > 512
            or any(c in value for c in "? #@%\\") or not value.isascii()
            or any(ord(c) < 33 for c in value)):
        raise ValueError("invalid API base URL")
    parts = urlsplit(value)
    host = parts.hostname
    if not host or parts.username is not None or parts.port == 0 or parts.netloc.endswith(":"):
        raise ValueError("invalid API origin")
    if parts.path and not PATH.fullmatch(parts.path.rstrip("/")):
        raise ValueError("invalid API base path")
    if local:
        if host not in LOOPBACK_HOSTS or parts.scheme not in ("http", "https"):
            raise ValueError("local gateways require an explicit loopback origin")
    else:
        if parts.scheme != "https" or not remote_approved or host in LOOPBACK_HOSTS:
            raise ValueError("remote gateway requires explicit HTTPS approval")
        try:
            address = ipaddress.ip_address(host)
        except ValueError:
            labels = host.split(".")
            if len(labels) < 2 or not labels[-1].isalpha() or not all(
                re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label) for label in labels
            ):
                raise ValueError("invalid remote hostname") from None
        else:
            if not address.is_global or address.is_multicast:
                raise ValueError("non-public remote IP")
    return parts


@dataclass(frozen=True)
class Limits:
    requests: int
    tokens: int
    spend_nano_usd: int = 0

    def __post_init__(self):
        integer(self.requests, maximum=10000)
        integer(self.tokens, maximum=10**8)
        integer(self.spend_nano_usd)


@dataclass(frozen=True)
class Pricing:
    tier: str
    fixed_nano_usd: int = 0
    max_nano_usd_per_token: int = 0
    subscription_requests: int = 0

    def __post_init__(self):
        if self.tier not in TIERS:
            raise ValueError("invalid billing tier")
        for amount in (self.fixed_nano_usd, self.max_nano_usd_per_token, self.subscription_requests):
            integer(amount, maximum=10**9)
        if self.tier == "paid":
            if not (self.fixed_nano_usd or self.max_nano_usd_per_token):
                raise ValueError("paid models require an authorized price bound")
        elif self.fixed_nano_usd or self.max_nano_usd_per_token:
            raise ValueError("prices require paid classification")
        if bool(self.subscription_requests) != (self.tier == "subscription"):
            raise ValueError("subscription requires a bounded request allowance")

    def estimate(self, tokens):
        if self.tier == "unknown":
            return None
        return self.fixed_nano_usd + self.max_nano_usd_per_token * tokens


@dataclass(frozen=True)
class ProviderProfile:
    id: str
    display_name: str
    protocol: str
    capabilities: tuple
    api_base_url: str
    api_key_env_var: str
    models: Mapping
    default_model: str
    limits: Limits
    enabled: bool = False
    execution: str = "remote"
    non_loopback_approved: bool = False
    authentication: str = "bearer"
    chat_path: str = "/chat/completions"
    models_path: str | None = None
    embedding_path: str = "/embeddings"
    embedding_dimensions: int = 0
    timeout_seconds: int = 10
    max_retries: int = 0
    max_context_tokens: int = 4096
    max_output_tokens: int = 256
    proposal_max_output_tokens: int | None = None
    output_token_parameter: str = "max_tokens"
    reservation_headroom_tokens: int = 0
    max_response_bytes: int = 65536
    json_response_format: bool = False
    model_identity_policy: str = "adapter-verified"
    model_aliases: Mapping = field(default_factory=dict)
    credential_boundary: str | None = None
    subscription_overages_disabled: bool = False
    forecast_path: str = "/forecast"
    forecast_max_horizon: int = 16
    forecast_quantiles: tuple = ()
    forecast_context: int = 512
    forecast_point_statistic: str = "mean"
    forecast_revision: str | None = None

    @property
    def origin(self):
        parts = urlsplit(self.api_base_url)
        return (parts.scheme, parts.hostname, parts.port or (443 if parts.scheme == "https" else 80))

    @property
    def is_go(self):
        parts = urlsplit(self.api_base_url)
        return parts.hostname == "opencode.ai" and parts.path.startswith("/inference/go")

    def shares_credentials_with(self, other):
        return (self.credential_boundary is not None
                and self.credential_boundary == other.credential_boundary
                and self.origin == other.origin
                and self.authentication == other.authentication)

    def __post_init__(self):
        identifier(self.id)
        if (not isinstance(self.display_name, str) or not 1 <= len(self.display_name) <= 80
                or not self.display_name.isprintable()):
            raise ValueError("invalid provider display name")
        if self.protocol not in ("openai-compatible", "opencode-go-system-one", "numerical-forecast-v1") or self.authentication != "bearer":
            raise ValueError("unsupported protocol or authentication")
        if self.model_identity_policy != "adapter-verified":
            raise ValueError("unsupported model identity policy")
        if self.execution not in ("remote", "local"):
            raise ValueError("unsupported execution mode")
        for value in (self.enabled, self.non_loopback_approved, self.json_response_format):
            boolean(value)
        boolean(self.subscription_overages_disabled)
        if self.credential_boundary is not None:
            identifier(self.credential_boundary)
        origin = endpoint(self.api_base_url, self.execution == "local", self.non_loopback_approved)
        if not isinstance(self.api_key_env_var, str) or not re.fullmatch(
            r"[A-Z_][A-Z0-9_]{0,79}", self.api_key_env_var
        ):
            raise ValueError("invalid credential environment reference")
        paths = (self.chat_path, self.embedding_path, self.forecast_path)
        if self.models_path is not None:
            paths += (self.models_path,)
        for path in paths:
            if not isinstance(path, str) or len(path) > 128 or not PATH.fullmatch(path):
                raise ValueError("invalid adapter path")
        capabilities = tuple(self.capabilities)
        if not capabilities or len(set(capabilities)) != len(capabilities) or set(capabilities) - CAPABILITIES:
            raise ValueError("unsupported capability")
        if self.protocol == "numerical-forecast-v1":
            if capabilities != ("forecast",) or self.execution != "remote":
                raise ValueError("numerical forecast profiles require HTTPS and only forecast capability")
            if self.forecast_point_statistic not in ("mean", "median"):
                raise ValueError("unsupported forecast point statistic")
            integer(self.forecast_context, 2, 512)
            integer(self.forecast_max_horizon, 1, 16)
            quantiles = tuple(self.forecast_quantiles)
            if (len(quantiles) > 9 or any(type(q) not in (int, float) or not 0 < q < 1 for q in quantiles)
                    or tuple(sorted(set(quantiles))) != quantiles):
                raise ValueError("invalid provider quantiles")
            object.__setattr__(self, "forecast_quantiles", quantiles)
            if self.forecast_revision is not None:
                identifier(self.forecast_revision)
        elif "forecast" in capabilities:
            raise ValueError("forecast requires a numerical protocol")
        if self.protocol == "opencode-go-system-one":
            if (self.api_base_url.rstrip("/") != SYSTEM_ONE_ORIGIN or capabilities != ("decision",)
                    or self.chat_path != "/systemone" or self.models_path or self.json_response_format):
                raise ValueError("unsupported System One profile")
        elif origin.hostname == "opencode.ai" and any(
            (origin.path.rstrip("/") + path).startswith("/inference/go/") for path in paths
        ):
            if (origin.port not in (None, 443) or capabilities != ("embedding",)
                    or origin.path.rstrip("/") != "/inference/go/openai/v1"
                    or self.embedding_path != "/embeddings" or self.models_path is not None):
                raise ValueError("OpenCode Go application traffic requires a supported decision or embedding contract")
        if "structured_output" in capabilities and "chat" not in capabilities:
            raise ValueError("structured output requires chat")
        if (self.protocol == "openai-compatible" and "decision" in capabilities
                and "structured_output" not in capabilities):
            raise ValueError("decision requires structured output")
        integer(self.embedding_dimensions, int("embedding" in capabilities), 4096)
        models = dict(self.models)
        if not models or self.default_model not in models or len(models) > 100:
            raise ValueError("default model must be allowlisted")
        for model, pricing in models.items():
            identifier(model)
            if not isinstance(pricing, Pricing):
                raise ValueError("invalid model pricing")
        if self.protocol == "opencode-go-system-one" and set(models) - SYSTEM_ONE_MODELS.keys():
            raise ValueError("System One model revision has no verified identity policy")
        aliases = dict(self.model_aliases)
        if aliases and self.protocol not in ("openai-compatible", "numerical-forecast-v1"):
            raise ValueError("model aliases require the OpenAI-compatible contract")
        response_ids = set()
        for requested, returned in aliases.items():
            if isinstance(returned, (list, tuple)):
                if self.protocol != "openai-compatible" or self.execution != "local" or not 1 <= len(returned) <= 100:
                    raise ValueError("multiple response aliases require a local OpenAI-compatible profile")
                aliases[requested] = returned = tuple(returned)
            else:
                returned = (returned,)
            for response_id in returned:
                if requested not in models or identifier(response_id) in models or response_id in response_ids:
                    raise ValueError("model alias must map an allowlisted request to a unique response ID")
                response_ids.add(response_id)
        object.__setattr__(self, "model_aliases", MappingProxyType(aliases))
        integer(self.timeout_seconds, 1, 60)
        integer(self.max_retries, 0, 3)
        integer(self.max_context_tokens, 256, 262144)
        integer(self.max_output_tokens, 1, 16384)
        if self.proposal_max_output_tokens is not None:
            integer(self.proposal_max_output_tokens, self.max_output_tokens, 16384)
        if self.output_token_parameter not in ("max_tokens", "max_completion_tokens"):
            raise ValueError("invalid output token parameter")
        integer(self.reservation_headroom_tokens, 0, 16384)
        integer(self.max_response_bytes, 256, 1048576)
        if not isinstance(self.limits, Limits):
            raise ValueError("invalid provider limits")
        object.__setattr__(self, "capabilities", capabilities)
        object.__setattr__(self, "models", MappingProxyType(models))


@dataclass(frozen=True)
class Route:
    provider: str
    model: str


@dataclass(frozen=True)
class Registry:
    mode: str
    limits: Limits
    providers: Mapping
    routes: Mapping

    def __post_init__(self):
        object.__setattr__(self, "providers", MappingProxyType(dict(self.providers)))
        object.__setattr__(self, "routes", MappingProxyType({k: tuple(v) for k, v in self.routes.items()}))

    def public_summary(self):
        return {
            "provider_name": "AI Gateway 2.0",
            "mode": self.mode,
            "external_inference_enabled": self.mode != "offline",
            "role_models": {r: " → ".join(f"{t.provider}/{t.model}" for t in chain)
                            for r, chain in self.routes.items()},
            "gateway_providers": [{
                "id": p.id, "name": p.display_name, "capabilities": list(p.capabilities),
                "enabled": p.enabled, "execution": p.execution,
                "models": {model: price.tier for model, price in p.models.items()},
                "model_aliases": dict(p.model_aliases),
                "usage_reporting": "opencode-go" if p.is_go else "unsupported",
                "availability": "unverified" if p.models_path else "manual-allowlist",
                "credential_configured": bool(os.environ.get(p.api_key_env_var, "").strip()),
            } for p in self.providers.values()],
        }


def parse_registry(raw):
    fields(raw, ("schema_version", "mode", "limits", "providers", "routes"))
    if type(raw["schema_version"]) is not int or raw["schema_version"] != 2 or raw["mode"] not in MODES:
        raise ValueError("unsupported gateway schema or mode")
    if not isinstance(raw["providers"], list) or not 1 <= len(raw["providers"]) <= 32:
        raise ValueError("invalid provider registry size")
    providers = {}
    key_references = {}
    for item in raw["providers"]:
        if not isinstance(item, dict) or not isinstance(item.get("models"), dict):
            raise ValueError("invalid provider profile")
        profile = ProviderProfile(**{
            **item, "limits": Limits(**item["limits"]),
            "models": {k: Pricing(**v) for k, v in item["models"].items()},
        })
        if profile.id in providers:
            raise ValueError("duplicate provider ID")
        previous = key_references.get(profile.api_key_env_var)
        if previous is not None and not profile.shares_credentials_with(previous):
            raise ValueError("shared credential reference requires the same origin and explicit trust boundary")
        providers[profile.id] = profile
        key_references[profile.api_key_env_var] = profile
    # A standalone forecast registry needs no council routes.
    if raw["routes"] or any("structured_output" in p.capabilities for p in providers.values()):
        fields(raw["routes"], ROLES)
    elif raw["routes"] != {}:
        raise ValueError("invalid routes")
    routes = {}
    for role, chain in raw["routes"].items():
        if not isinstance(chain, list) or not 1 <= len(chain) <= len(providers):
            raise ValueError("invalid route chain")
        candidates = []
        for item in chain:
            fields(item, ("provider",), ("model",))
            profile = providers.get(identifier(item["provider"]))
            if profile is None or "structured_output" not in profile.capabilities:
                raise ValueError("council route requires structured output")
            model = identifier(item.get("model", profile.default_model))
            if model not in profile.models or any(r.provider == profile.id for r in candidates):
                raise ValueError("unapproved model or repeated fallback provider")
            candidates.append(Route(profile.id, model))
        routes[role] = tuple(candidates)
    return Registry(raw["mode"], Limits(**raw["limits"]),
                    providers, routes)


def load_registry(path: Path):
    with path.open("rb") as handle:
        raw = handle.read(262145)
    if len(raw) > 262144:
        raise ValueError("gateway configuration too large")
    return parse_registry(strict_json(raw))


def token_capacity(profile, body, output):
    """One conservative estimate plus approved headroom, separate from transmitted max_tokens."""
    input_estimate = len(body) + 64
    if input_estimate > profile.max_context_tokens:
        raise AttemptError("context_limit_exceeded")
    estimated = input_estimate + output
    return estimated, estimated + profile.reservation_headroom_tokens


def reasoning_tokens(response):
    usage = response.get("usage")
    if usage is None:
        return None
    details = usage.get("completion_tokens_details")
    if details is None:
        return None
    if not isinstance(details, dict):
        raise ValueError("invalid completion token details")
    if "reasoning_tokens" not in details:
        return None
    return integer(details["reasoning_tokens"], 0, usage.get("completion_tokens", usage["total_tokens"]))


def reconcile_usage(estimated, reserved, price, reported=None, reported_cost=None, reasoning=None, *, state=None):
    """Pending and unreported usage keep their full reservation. Overages remain visible."""
    ceiling = price.estimate(reserved)
    tokens = reserved if reported is None else reported
    cost = ceiling if reported_cost is None else reported_cost
    if (reported is not None and reported > reserved) or (reported_cost is not None and reported_cost > ceiling):
        state = "overage"
        cost = max(cost, price.estimate(max(reserved, tokens)))
    elif state is None:
        state = "unavailable" if reported is None else "reconciled"
    return {"estimated_tokens": estimated, "reserved_tokens": reserved, "reported_tokens": reported,
            "reasoning_tokens": reasoning, "charged_tokens": tokens, "reserved_cost_nano_usd": ceiling,
            "reported_cost_nano_usd": reported_cost, "charged_nano_usd": cost, "usage_state": state}


class AttemptError(Exception):
    """A fixed, safe-to-display transport or policy classification."""

    def __init__(self, reason, *, metadata=None):
        super().__init__(reason)
        self.metadata = metadata


class Transport(Protocol):
    def __call__(self, profile: ProviderProfile, path: str, secret: str, body: bytes | None) -> bytes: ...


def http_transport(profile, path, secret, body, *, deadline=None):
    parts = endpoint(profile.api_base_url, profile.execution == "local", profile.non_loopback_approved)
    paths = (profile.chat_path, profile.embedding_path, profile.models_path, getattr(profile, "forecast_path", None))
    if path not in paths or not isinstance(path, str):
        raise AttemptError("adapter_path_blocked")
    port = parts.port or (443 if parts.scheme == "https" else 80)

    def connect(address, timeout, source_address=None):
        # Resolve once and connect to the checked numeric address. TLS still verifies the configured host.
        infos = socket.getaddrinfo(address[0], address[1], type=socket.SOCK_STREAM)
        addresses = [ipaddress.ip_address(info[4][0]) for info in infos]
        for ip in addresses:
            allowed = ip.is_loopback if profile.execution == "local" else ip.is_global and not ip.is_multicast
            if not allowed:
                raise AttemptError("network_destination_blocked")
        if not addresses:
            raise AttemptError("unreachable")
        if deadline is not None:
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError
            timeout = min(timeout, remaining)
        return socket.create_connection((str(addresses[0]), address[1]), timeout, source_address)

    connection_type = http.client.HTTPSConnection if parts.scheme == "https" else http.client.HTTPConnection
    connection = connection_type(parts.hostname, port, timeout=profile.timeout_seconds)
    connection._create_connection = connect
    timer = None
    response = None
    try:
        if deadline is not None:
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError
            connection.timeout = min(connection.timeout, remaining)
            connection.connect()
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError
            connected_socket = connection.sock
            connected_socket.settimeout(remaining)

            def interrupt():
                try:
                    connected_socket.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

            # The socket timeout is per operation. Interrupt even a response that dribbles bytes.
            timer = threading.Timer(remaining, interrupt)
            timer.daemon = True
            timer.start()
        headers = {"Accept": "application/json"}
        if secret:
            headers["Authorization"] = f"Bearer {secret}"
        if body is not None:
            headers["Content-Type"] = "application/json"
        connection.request("GET" if body is None else "POST", parts.path.rstrip("/") + path,
                           body=body, headers=headers)
        response = connection.getresponse()
        if 300 <= response.status < 400:
            raise AttemptError("redirect_blocked")
        if response.status in (401, 403):
            raise AttemptError("authentication_failed")
        if response.status != 200:
            raise AttemptError(f"http_{response.status}")
        raw = response.read(profile.max_response_bytes + 1)
        if deadline is not None and monotonic() >= deadline:
            raise TimeoutError
        return raw
    except TimeoutError:
        raise AttemptError("timeout") from None
    except (OSError, http.client.HTTPException):
        if deadline is not None and monotonic() >= deadline:
            raise AttemptError("timeout") from None
        raise AttemptError("unreachable") from None
    finally:
        if timer is not None:
            timer.cancel()
        if response is not None:
            response.close()
        connection.close()


@dataclass(frozen=True)
class ResearchInput:
    experiment_id: str
    dataset_sha256: str
    bars_count: int
    structures_count: int
    fills_count: int
    orders_denied_count: int

    first_close_cents: int | None = None
    last_close_cents: int | None = None
    structure_kinds: tuple = ()
    structure_directions: tuple = ()
    closed_trades: int = 0
    rejections: int = 0
    drawdown_cents: int | None = None
    previous_close_cents: int | None = None
    benchmark: tuple = ()
    mock_macro: tuple = ()
    scoped: dict | None = None

    def body(self, role):
        if self.scoped is not None:
            return self.scoped
        bars = {"development_bars": self.bars_count}
        prices = {"first_close_cents": self.first_close_cents, "last_close_cents": self.last_close_cents}
        structure = {"structure_events": self.structures_count}
        risk = {"risk_rejections": self.rejections, "drawdown_cents": self.drawdown_cents,
                "orders_denied": self.orders_denied_count}
        if role == "MacroAnalyst":
            return {**bars, **prices, **({"synthetic_macro": dict(self.mock_macro)} if self.mock_macro else {})}
        if role == "PredictionAnalyst":
            return {**bars, "previous_close_cents": self.previous_close_cents,
                    "last_close_baseline_cents": self.last_close_cents,
                    **({"synthetic_benchmark": dict(self.benchmark)} if self.benchmark else {})}
        if role == "StructureAnalyst":
            return {**bars, **structure, "by_kind": dict(self.structure_kinds),
                    "by_direction": dict(self.structure_directions)}
        if role == "RiskReviewer":
            return risk
        if role == "ChallengerProposer":
            return {**bars, **structure, "closed_trades": self.closed_trades, "fills": self.fills_count}
        if role == "Evaluator":
            return {**bars, **risk, "closed_trades": self.closed_trades}
        return {**bars, **structure, "risk_rejections": self.rejections, "fills": self.fills_count}


def synthetic_cents(value):
    if value is None:
        return None
    if not isinstance(value, str) or not re.fullmatch(r"-?[0-9]{1,8}(?:\.[0-9]{1,8})?", value):
        raise ValueError("invalid synthetic monetary evidence")
    return int(Decimal(value) * 100)


def selected_counts(values, names):
    return tuple((name, integer(values.get(name, 0))) for name in names)


class OpenCodeGoUsage:
    """The account-level meters documented by OpenCode Go."""

    @staticmethod
    def decode(payload):
        meters = payload["usage"]
        result = {}
        for name in ("rolling", "weekly", "monthly"):
            value = meters[name]
            status = value["status"]
            if status not in ("ok", "rate-limited"):
                raise ValueError("invalid usage meter status")
            percent = integer(value["percent"], 0, 100)
            if (status == "rate-limited") != (percent == 100):
                raise ValueError("inconsistent usage meter")
            reset = value["resetsAt"]
            if not isinstance(reset, str) or len(reset) > 35:
                raise ValueError("invalid usage reset")
            timestamp = datetime.fromisoformat(reset.replace("Z", "+00:00"))
            if timestamp.tzinfo is None:
                raise ValueError("usage reset timezone missing")
            result[name] = {"status": status, "used_percent": percent,
                            "remaining_percent": 100 - percent, "resets_at": timestamp.isoformat()}
        return result


@dataclass(frozen=True)
class EmbeddingResult:
    model: str
    values: tuple[float, ...]


@dataclass(frozen=True)
class DecisionResult:
    model: str
    decision: str


class Adapter(Protocol):
    def request(self, capability: str, target: Route, role: str, evidence: ResearchInput) -> tuple[str, dict]: ...
    def decode(self, capability: str, model: str, response: dict, evidence): ...
    def usage_tokens(self, response: dict) -> int | None: ...


class OpenAICompatibleAdapter:
    def __init__(self, profile):
        self.profile = profile

    def request(self, capability, target, role, evidence):
        scoped = evidence.body(role)
        data = json.dumps(scoped, separators=(",", ":"))
        if capability == "embedding":
            return self.profile.embedding_path, {
                "input": [data], "model": target.model, "dimensions": self.profile.embedding_dimensions,
                "encoding_format": "float",
            }
        with_proposal = capability == "structured_output" and "candidate_grid" in scoped
        output = self.profile.max_output_tokens
        instruction = 'Return only JSON: {"summary":"1–30 words","limits_mutable":false}.'
        if capability == "decision":
            instruction = 'Return only JSON with decision: needs_review or abstain.'
        if with_proposal:
            output = self.profile.proposal_max_output_tokens or output
            instruction = proposal_prompt(scoped)
        body = {
            "model": target.model, self.profile.output_token_parameter: output,
            "messages": [{"role": "system", "content": f"Research only. Role: {role}. {instruction}"},
                         {"role": "user", "content": data}],
        }
        if self.profile.json_response_format:
            body["response_format"] = {"type": "json_object"}
        return self.profile.chat_path, body

    def usage_tokens(self, response):
        if "usage" not in response:
            return None
        usage = response["usage"]
        total = integer(usage["total_tokens"], 0, 10**8)
        components = [integer(usage[key], 0, total)
                      for key in ("prompt_tokens", "completion_tokens") if key in usage]
        if len(components) == 2 and sum(components) != total:
            raise ValueError("inconsistent token components")
        reasoning_tokens(response)
        return total

    def decode(self, capability, model, response, evidence):
        aliases = self.profile.model_aliases.get(model, ())
        if isinstance(aliases, str):
            aliases = (aliases,)
        if response.get("model") not in (model, *aliases):
            if capability == "embedding":
                raise ValueError("model identity mismatch")
            raise AttemptError("response_unexpected_model")
        if capability == "embedding":
            item, = response["data"]
            values = item["embedding"]
            if (type(item["index"]) is not int or item["index"] != 0 or not isinstance(values, list)
                    or len(values) != self.profile.embedding_dimensions
                    or any(type(x) not in (int, float) or not math.isfinite(x) for x in values)):
                raise ValueError("invalid embedding")
            return EmbeddingResult(model, tuple(map(float, values)))
        choices = response.get("choices")
        if not isinstance(choices, list) or len(choices) != 1 or not isinstance(choices[0], dict):
            raise AttemptError("response_invalid_schema")
        first = choices[0]
        finish = first.get("finish_reason")
        if finish == "length":
            raise AttemptError("response_truncated")
        if finish != "stop":
            raise AttemptError("response_unsupported_finish_reason")
        message = first.get("message")
        if message is not None and not isinstance(message, dict):
            raise AttemptError("response_invalid_schema")
        content = (message or {}).get("content")
        if content is None or (isinstance(content, str) and not content.strip()):
            raise AttemptError("response_missing_content")
        if not isinstance(content, str):
            raise AttemptError("response_invalid_schema")
        try:
            result = strict_json(content)
        except (ValueError, RecursionError):
            raise AttemptError("response_malformed_json") from None
        scoped = getattr(evidence, "scoped", None) or {}
        if capability == "structured_output" and "candidate_grid" in scoped:
            return validate_selection(result, scoped["candidate_grid"], scoped["evidence"])
        try:
            if capability == "decision":
                fields(result, ("decision",))
                if result["decision"] not in DECISIONS:
                    raise ValueError()
                return DecisionResult(model, result["decision"])
            fields(result, ("summary", "limits_mutable"))
            summary = result["summary"]
            if (result["limits_mutable"] is not False or not isinstance(summary, str)
                    or not summary.isprintable() or len(summary) > 512 or not 1 <= len(summary.split()) <= 30):
                raise ValueError()
        except (TypeError, ValueError):
            raise AttemptError("response_invalid_schema") from None
        return summary


class SystemOneAdapter:
    """Documented OpenCode Go endpoint and TypeSafe Choice response."""

    def __init__(self, profile):
        self.profile = profile

    def request(self, capability, target, role, evidence):
        if capability != "decision":
            raise AttemptError("capability_unsupported")
        return self.profile.chat_path, {
            "model": target.model,
            "state": json.dumps(evidence.body(role), separators=(",", ":")),
            "questions": {"research_review": {
                "type": "choice",
                "instructions": "Choose a research review status for this synthetic observation.",
                "criteria": {
                    "needs_review": "The synthetic observation warrants manual research review.",
                    "abstain": "The available information is insufficient to suggest review.",
                },
            }},
        }

    def usage_tokens(self, response):
        usage = response["usage"]
        return integer(integer(usage["input_tokens"]) + integer(usage["output_tokens"]), 0, 10**8)

    def decode(self, capability, model, response, evidence):
        if response["model"] != SYSTEM_ONE_MODELS[model]:
            raise ValueError("model identity mismatch")
        answers = response["answers"]
        fields(answers, ("research_review",))
        answer = answers["research_review"]
        fields(answer, ("type", "choice", "confidence", "probabilities"))
        if answer["type"] != "choice" or answer["choice"] not in DECISIONS:
            raise ValueError("invalid decision type or choice")
        probabilities = answer["probabilities"]
        fields(probabilities, DECISIONS)
        if any(type(n) not in (float, int) or not 0 <= n <= 1
               for n in [answer["confidence"], *probabilities.values()]):
            raise ValueError("invalid decision probability")
        if (not math.isclose(sum(probabilities.values()), 1.0, abs_tol=0.001)
                or probabilities[answer["choice"]] != max(probabilities.values())):
            raise ValueError("inconsistent decision probabilities")
        return DecisionResult(response["model"], answer["choice"])


class NumericalForecastAdapter:
    """Strict v1 interchange for dedicated numerical model deployments."""

    def __init__(self, profile):
        self.profile = profile

    def request(self, capability, target, role, evidence):
        evidence.authorize_remote()
        p = self.profile
        if (evidence.horizon > p.forecast_max_horizon or len(evidence.window) > p.forecast_context
                or set(evidence.quantiles) - set(p.forecast_quantiles)
                or evidence.point_statistic != p.forecast_point_statistic):
            raise AttemptError("forecast_capability_mismatch")
        return p.forecast_path, {
            "model": target.model, "start_utc": evidence.window[0].start.isoformat(),
            "origin_utc": evidence.origin.isoformat(), "frequency_seconds": evidence.frequency_seconds,
            "close": [row.close for row in evidence.window], "horizon": evidence.horizon,
            "quantiles": list(evidence.quantiles), "point_statistic": evidence.point_statistic,
        }

    def usage_tokens(self, response):
        return None if "usage" not in response else integer(response["usage"]["total_tokens"], 0, 10**8)

    def decode(self, capability, model, response, evidence):
        fields(response, ("model", "origin_utc", "points", "point_statistic"),
               ("revision", "quantiles", "usage", "reported_cost_nano_usd"))
        if response["model"] not in (model, self.profile.model_aliases.get(model, model)):
            raise ValueError("model identity mismatch")
        if (response["origin_utc"] != evidence.origin.isoformat()
                or response["point_statistic"] != evidence.point_statistic):
            raise ValueError("forecast origin or point statistic mismatch")
        revision = response.get("revision")
        if revision is not None:
            identifier(revision)
        if self.profile.forecast_revision is not None and revision != self.profile.forecast_revision:
            raise ValueError("forecast revision mismatch")
        quantiles = response.get("quantiles", [])
        if not isinstance(quantiles, list) or not isinstance(response["points"], list):
            raise ValueError("expected forecast arrays")
        for item in quantiles:
            fields(item, ("level", "values"))
            if type(item["level"]) not in (int, float) or not isinstance(item["values"], list):
                raise ValueError("invalid quantile entry")
        return validate_values(evidence, response["points"],
                               ((item["level"], item["values"]) for item in quantiles), revision)


ADAPTERS = {
    "openai-compatible": OpenAICompatibleAdapter, "opencode-go-system-one": SystemOneAdapter,
    "numerical-forecast-v1": NumericalForecastAdapter,
}


@dataclass
class Usage:
    attempts: int = 0
    successful: int = 0
    failed: int = 0
    reserved_tokens: int = 0
    estimated_tokens: int = 0
    usage_unavailable: int = 0
    reported_tokens: int = 0
    charged_tokens: int = 0
    estimated_nano_usd: int = 0
    charged_nano_usd: int = 0
    reported_cost_nano_usd: int | None = None
    overage: bool = False
    latency_ms: float = 0.0

    def snapshot(self, limits):
        return {
            **vars(self), "remaining_requests": max(0, limits.requests - self.attempts),
            "remaining_tokens": max(0, limits.tokens - self.charged_tokens),
            "spending_ceiling_nano_usd": limits.spend_nano_usd,
            "remaining_nano_usd": max(0, limits.spend_nano_usd - self.charged_nano_usd),
        }


class AIGateway:
    """Session-scoped accounting and single-flight execution over approved observations."""

    provider_id = "ai-gateway-v2"

    def __init__(self, registry, *, paid_authorized=False, transport=None, broker_managed=False, strict_usage=False):
        self._config = registry
        self._broker_managed = broker_managed
        self._strict_usage = strict_usage
        self._paid_authorized = boolean(paid_authorized)
        self._transport = transport if transport is not None else http_transport
        self._mock = transport is not None
        self._keys = {p.id: os.environ.get(p.api_key_env_var, "").strip() for p in registry.providers.values()}
        self._lock = threading.Lock()
        self._session = Usage()
        self._provider = {p: Usage() for p in registry.providers}
        self._available = {}
        self._evidence = {}
        self._subscription = {}
        self._subscription_caps = {}
        self._provider_usage = {}
        for profile in registry.providers.values():
            for price in profile.models.values():
                if price.tier == "subscription":
                    origin = profile.origin
                    old_cap = self._subscription_caps.get(origin, price.subscription_requests)
                    self._subscription_caps[origin] = min(old_cap, price.subscription_requests)
        self._inflight = {}
        self._completed = {}
        self._forecast_calls = {}
        self._events = []
        self._fallback = OfflineRuleCouncilProvider()
        # Session authorization, credentials and availability must never be reused through a persisted cache.
        self.cache_binding = f"{self.provider_id}:{os.urandom(16).hex()}"

    @property
    def config(self):
        return self._config

    @property
    def paid_usage_authorized(self):
        return self._paid_authorized

    def register_development_observation(self, experiment_id, dataset_sha256, evidence):
        """Called by the trusted runtime with evidence extracted from a verified completed ledger run."""
        if (dataset_sha256 not in APPROVED_SYNTHETIC_FIXTURE_HASHES
                or evidence.get("partition") != "development"
                or evidence.get("approved_synthetic_observation") is not True):
            return
        if not re.fullmatch(r"[0-9a-f]{64}", experiment_id):
            raise ValueError("invalid experiment identity")
        structure = evidence["structure_summary"]
        prices = evidence.get("price_range", {})
        metrics = evidence.get("dev_metrics", {})
        lab = evidence.get("forecast_lab", {})
        benchmark = tuple((name, integer(lab[name])) for name in (
            "matched", "contradictions", "insufficient", "under_baseline", "late", "unavailable",
            "cost_unknown", "estimated_nano_usd", "peak_memory_mib",
        ) if lab.get(name) is not None)
        mock_macro = ()
        if self._mock and (macro := evidence.get("macro")) is not None:
            from azworxquant.v6.macro import analyst_evidence, fixture_rows, snapshot

            verified = analyst_evidence(snapshot(fixture_rows(), macro["as_of"]))
            if macro != verified:
                raise ValueError("mock macro evidence must match the approved fixture")
            mock_macro = tuple((row["indicator"], row["actual"]) for row in verified["observations"]
                               if row["indicator"] in {"CPIAUCSL", "DFEDTARU", "DGS2", "DGS10", "DFII10"})
        item = ResearchInput(
            experiment_id, dataset_sha256, integer(evidence["bars_count"]),
            integer(structure["total"]), integer(evidence["fills_count"]), integer(evidence["orders_denied_count"]),
            synthetic_cents(prices.get("first_close")), synthetic_cents(prices.get("last_close")),
            selected_counts(structure.get("by_kind", {}), ("pivot", "bos", "choch", "sweep", "fvg", "order_block")),
            selected_counts(structure.get("by_direction", {}), ("up", "down")),
            integer(metrics.get("closed_trades", 0)), integer(metrics.get("rejections", 0)),
            synthetic_cents(metrics.get("drawdown_usd")), synthetic_cents(prices.get("previous_close")), benchmark, mock_macro,
        )
        with self._lock:
            previous = self._evidence.setdefault(experiment_id, item)
            if previous != item:
                raise ValueError("experiment evidence changed during this session")

    def _key(self, profile):
        secret = self._keys[profile.id]
        if not secret or len(secret) > 4096 or any(not 33 <= ord(c) <= 126 for c in secret):
            raise AttemptError("credential_unavailable")
        if any(secret == key and not profile.shares_credentials_with(self.config.providers[name])
               for name, key in self._keys.items() if name != profile.id):
            raise AttemptError("credential_reused_across_providers")
        return secret

    def _exchange(self, profile, path, payload, *, destination=None):
        secret = self._key(profile)
        raw = self._transport(profile if destination is None else destination, path, secret, payload)
        if len(raw) > profile.max_response_bytes:
            raise AttemptError("response_too_large")
        if any(key.encode() in raw for key in self._keys.values() if key and len(key) >= 4):
            raise AttemptError("credential_in_response")
        chat = profile.protocol == "openai-compatible" and path == profile.chat_path
        try:
            response = strict_json(raw)
        except (ValueError, TypeError, RecursionError):
            if chat:
                raise AttemptError("response_malformed_json") from None
            raise
        if not isinstance(response, dict):
            if chat:
                raise AttemptError("response_invalid_schema")
            raise ValueError("expected response object")
        return response

    def fetch_provider_usage(self, provider_id):
        profile = self.config.providers[provider_id]
        if not profile.enabled or self.config.mode == "offline":
            return {"status": "disabled", "meters": None}
        if not profile.is_go:
            return {"status": "unsupported", "meters": None}
        destination = SimpleNamespace(
            id=profile.id, api_base_url="https://opencode.ai", execution="remote",
            non_loopback_approved=True, chat_path=None, embedding_path=None, models_path=GO_USAGE_PATH,
            timeout_seconds=profile.timeout_seconds, max_response_bytes=profile.max_response_bytes,
        )
        if profile.origin != ("https", "opencode.ai", 443):
            raise AttemptError("usage_origin_mismatch")
        try:
            meters = OpenCodeGoUsage.decode(self._exchange(profile, GO_USAGE_PATH, None, destination=destination))
            report = {"status": "available", "meters": meters}
        except Exception:
            report = {"status": "unavailable", "meters": None}
        with self._lock:
            self._provider_usage[(profile.origin, profile.api_key_env_var)] = (perf_counter(), report)
        return {"status": report["status"], "meters": None if report["meters"] is None else
                {name: dict(meter) for name, meter in report["meters"].items()}}

    def discover_models(self, provider_id=None):
        result = {}
        profiles = self.config.providers.values() if provider_id is None else (self.config.providers[provider_id],)
        for p in profiles:
            if not p.enabled or self.config.mode == "offline":
                result[p.id] = {"status": "disabled", "models": []}
                continue
            if p.models_path is None:
                result[p.id] = {"status": "manual-allowlist", "models": sorted(p.models)}
                continue
            try:
                data = self._exchange(p, p.models_path, None)["data"]
                if not isinstance(data, list):
                    raise ValueError("invalid model list")
                listed = frozenset(identifier(m["id"]) for m in data)
                available = set(p.models) & listed
                for model, aliases in p.model_aliases.items():
                    if listed.intersection((aliases,) if isinstance(aliases, str) else aliases):
                        available.add(model)
                available = frozenset(available)
                status = "verified-allowlist"
            except Exception:
                available, status = frozenset(), "discovery_failed"
            with self._lock:
                self._available[p.id] = available
                self._completed.clear()
            result[p.id] = {"status": status, "models": sorted(available)}
        return {"ok": all(v["status"] != "discovery_failed" for v in result.values()), "providers": result}

    def health_check(self):
        result = self.discover_models()
        return {**result, "reachable": result["ok"] and any(
            v["status"] == "verified-allowlist" for v in result["providers"].values())}

    def _reserve(self, p, model, capability, tokens):
        price = p.models[model]
        if not p.enabled or self.config.mode == "offline":
            raise AttemptError("external_inference_disabled")
        if capability not in p.capabilities:
            raise AttemptError("capability_unsupported")
        if p.models_path and model not in self._available.get(p.id, ()):
            raise AttemptError("model_availability_unverified")
        if price.tier == "unknown":
            raise AttemptError("unknown_pricing")
        if price.tier == "paid" and (self.config.mode != "budget-controlled" or not self.paid_usage_authorized):
            raise AttemptError("paid_usage_blocked")
        if price.tier == "subscription" and self.config.mode == "free-only":
            raise AttemptError("subscription_usage_blocked")
        subscription_key = p.origin
        used = self._subscription.get(subscription_key, 0)
        if price.tier == "subscription":
            if used >= self._subscription_caps[subscription_key]:
                raise AttemptError("subscription_exhausted")
            if p.is_go:
                if not p.subscription_overages_disabled:
                    raise AttemptError("subscription_overages_not_disabled")
                checked_at, report = self._provider_usage.get((p.origin, p.api_key_env_var), (0, {}))
                if report.get("status") != "available" or perf_counter() - checked_at > 300:
                    raise AttemptError("provider_allowance_unavailable")
                if any(m["remaining_percent"] == 0 for m in report["meters"].values()):
                    raise AttemptError("provider_allowance_exhausted")
        cost = price.estimate(tokens)
        budgets = ((self._session, self.config.limits), (self._provider[p.id], p.limits))
        for usage, limit in budgets:
            if (usage.overage or usage.attempts >= limit.requests
                    or usage.charged_tokens + tokens > limit.tokens
                    or usage.charged_nano_usd + cost > limit.spend_nano_usd):
                raise AttemptError("budget_exhausted")
        for usage, _ in budgets:
            usage.attempts += 1
            usage.reserved_tokens += tokens
            usage.charged_tokens += tokens
            usage.estimated_nano_usd += cost
            usage.charged_nano_usd += cost
        if price.tier == "subscription":
            self._subscription[subscription_key] = used + 1

    def _execute(self, route, capability, role, evidence, fallback=False, *, single_attempt=False):
        profile = self.config.providers[route.provider]
        if capability not in profile.capabilities:
            raise AttemptError("capability_unsupported")
        adapter: Adapter = ADAPTERS[profile.protocol](profile)
        path, payload = adapter.request(capability, route, role, evidence)
        body = json.dumps(payload, separators=(",", ":"), ensure_ascii=True).encode()
        output = (payload.get(profile.output_token_parameter, 0)
                  if isinstance(adapter, OpenAICompatibleAdapter)
                  else profile.max_output_tokens)
        estimated, tokens = token_capacity(profile, body, output)
        price = profile.models[route.model]
        self._key(profile)
        for attempt in range(1 if single_attempt else profile.max_retries + 1):
            if not self._broker_managed:
                with self._lock:
                    self._reserve(profile, route.model, capability, tokens)
            start = perf_counter()
            accounting = reconcile_usage(estimated, tokens, price, state="pending")
            invalid_usage = False
            failure = None
            diagnostic = None
            committed = not self._broker_managed
            try:
                response = self._exchange(profile, path, body)
                committed = True
                try:
                    reported = adapter.usage_tokens(response)
                    cost = (integer(response["reported_cost_nano_usd"])
                            if "reported_cost_nano_usd" in response else None)
                    reasoning = reasoning_tokens(response) if isinstance(adapter, OpenAICompatibleAdapter) else None
                    accounting = reconcile_usage(estimated, tokens, price, reported, cost, reasoning)
                except (KeyError, TypeError, ValueError):
                    invalid_usage = True
                    accounting["usage_state"] = "invalid"
                    raise
                if accounting["usage_state"] == "overage" and (self._strict_usage or profile.reservation_headroom_tokens):
                    raise AttemptError("provider_usage_overage", metadata=accounting)
                value = adapter.decode(capability, route.model, response, evidence)
                displayed = (response["model"],)
                if isinstance(value, (str, dict)):
                    displayed += (json.dumps(value, ensure_ascii=False) if isinstance(value, dict) else value,)
                if capability == "forecast" and value.revision:
                    displayed += (value.revision,)
                if any(key and key in text for key in self._keys.values() for text in displayed):
                    raise AttemptError("credential_in_response")
            except ProposalViolation as exc:
                failure = "response_invalid_schema"
                diagnostic = exc.diagnostic
            except AttemptError as exc:
                label = str(exc)
                failure = label if ATTEMPT_FAILURE.fullmatch(label) else "transport_failed"
                if self._broker_managed and exc.metadata and "usage_state" in exc.metadata:
                    accounting = exc.metadata
                    committed = True
            except Exception:
                failure = "invalid_usage" if invalid_usage else "invalid_response"
            latency = round((perf_counter() - start) * 1000, 3)
            if not committed:
                accounting = {key: None for key in accounting}
                accounting["usage_state"] = "unconfirmed"
            with self._lock:
                if committed:
                    for usage in (self._session, self._provider[profile.id]):
                        usage.successful += failure is None
                        usage.failed += failure is not None
                        usage.latency_ms += latency
                        usage.estimated_tokens += accounting["estimated_tokens"]
                        reported = accounting["reported_tokens"]
                        usage.reported_tokens += reported or 0
                        usage.usage_unavailable += reported is None
                        usage.overage |= accounting["usage_state"] in ("invalid", "overage")
                        if self._broker_managed:
                            usage.attempts += 1
                            usage.reserved_tokens += accounting["reserved_tokens"]
                            usage.estimated_nano_usd += accounting["reserved_cost_nano_usd"]
                            usage.charged_tokens += accounting["charged_tokens"]
                            usage.charged_nano_usd += accounting["charged_nano_usd"]
                        else:
                            usage.charged_tokens += accounting["charged_tokens"] - tokens
                            usage.charged_nano_usd += accounting["charged_nano_usd"] - price.estimate(tokens)
                        reported_cost = accounting["reported_cost_nano_usd"]
                        if reported_cost is not None:
                            usage.reported_cost_nano_usd = (usage.reported_cost_nano_usd or 0) + reported_cost
                meta = {
                    "provider": profile.id, "requested_model": route.model,
                    "returned_model": response["model"] if failure is None else None,
                    "model_revision": (value.revision if failure is None and capability == "forecast"
                                       else response["model"] if failure is None
                                       and profile.protocol == "opencode-go-system-one" else None),
                    "capability": capability, "role": role,
                    "latency_ms": latency, "result": failure or "success",
                    "transport": "mock" if self._mock else profile.execution,
                    "retry": bool(attempt), "fallback": fallback,
                    "finish_reason": ("stop" if failure is None and profile.protocol == "openai-compatible"
                                      and capability != "embedding" else None),
                    **accounting, "estimated_nano_usd": accounting["reserved_cost_nano_usd"],
                    "billing_tier": price.tier,
                    "execution_mode": ("mock-ai" if self._mock else "external-ai") if failure is None else "failed",
                }
                if diagnostic is not None:
                    meta["proposal_validation"] = diagnostic
                self._events.append(meta)
            if failure is None:
                return value, latency, dict(meta)
            if failure not in TRANSIENT:
                break
        raise AttemptError(failure, metadata=dict(meta))

    def _approved_input(self, context):
        key = context.get("experiment_id")
        evidence = self._evidence.get(key) if isinstance(key, str) else None
        if (evidence is None or context.get("dataset") != evidence.dataset_sha256
                or context.get("synthetic_authorized") is not True
                or context.get("provenance_source") != "approved-synthetic-fixture"):
            raise AttemptError("private_evidence_blocked")
        return evidence

    def _council(self, role, context, evidence):
        routes = self.config.routes[role]
        tier = self.config.providers[routes[0].provider].models[routes[0].model].tier
        for index, route in enumerate(routes):
            if self.config.providers[route.provider].models[route.model].tier != tier:
                reason = "fallback_billing_tier_mismatch"
                break
            try:
                summary, latency, meta = self._execute(route, "structured_output", role, evidence, bool(index))
                return {
                    "role": role, "provider": f"{route.provider}:{route.model}", "summary": summary,
                    "requested_model": route.model, "returned_model": meta["returned_model"],
                    "latency_ms": latency, "limits_mutable": False,
                    "prior_episode_count": len(context.get("prior_episodes", [])),
                    "execution_mode": "mock-ai" if self._mock else "external-ai",
                }
            except AttemptError as exc:
                reason = str(exc)
                if reason not in TRANSIENT:
                    break
        return self._offline(role, context, reason)

    def _offline(self, role, context, reason):
        with self._lock:
            self._events.append({"role": role, "result": reason, "transport": "deterministic-fallback"})
        return {**self._fallback.synthesize(role, context),
                "execution_mode": "deterministic-fallback", "fallback_reason": reason}

    def synthesize(self, role, context):
        if role not in self.config.routes:
            raise ValueError("unknown council role")
        if self.config.mode == "offline":
            return self._offline(role, context, "external_inference_disabled")
        try:
            evidence = self._approved_input(context)
        except AttemptError as exc:
            return self._offline(role, context, str(exc))
        key = (role, evidence)
        with self._lock:
            completed = self._completed.get(key)
            pending = self._inflight.get(key)
            if completed is not None:
                return {**completed, "execution_mode": "cached",
                        "prior_episode_count": len(context.get("prior_episodes", []))}
            if pending is None:
                self._inflight[key] = Future()
        if pending is not None:
            return {**pending.result(), "execution_mode": "cached"}
        future = self._inflight[key]
        try:
            result = self._council(role, context, evidence)
            if result["execution_mode"] in ("external-ai", "mock-ai"):
                with self._lock:
                    self._completed[key] = dict(result)
            future.set_result(dict(result))
            return result
        except BaseException as exc:
            future.set_exception(exc)
            raise
        finally:
            with self._lock:
                del self._inflight[key]

    def smoke(self, provider_id, model, context, *, endpoint_authorized, cost_authorized):
        if endpoint_authorized is not True or cost_authorized is not True:
            raise AttemptError("endpoint_and_cost_authorization_required")
        profile = self.config.providers[provider_id]
        if model not in profile.models:
            raise AttemptError("model_not_allowlisted")
        evidence = self._approved_input(context)
        capability, role = next(((cap, role) for cap, role in (
            ("structured_output", "MacroAnalyst"), ("decision", "ResearchDecision"),
            ("embedding", "SemanticMemory"), ("chat", "MacroAnalyst")) if cap in profile.capabilities), (None, None))
        if capability is None:
            raise AttemptError("capability_unsupported")
        if profile.models_path:
            self.discover_models(provider_id)
        if profile.is_go and profile.models[model].tier == "subscription":
            self.fetch_provider_usage(provider_id)
        return self._execute(Route(provider_id, model), capability, role, evidence, single_attempt=True)[2]

    def forecast(self, request: ForecastRequest):
        expected_mode = "mock" if self._mock else "remote"
        profile = self.config.providers.get(request.provider)
        if (request.execution != expected_mode or profile is None
                or request.model not in profile.models or "forecast" not in profile.capabilities):
            raise AttemptError("forecast_profile_mismatch")
        request.authorize_remote()
        with self._lock:
            pending = self._forecast_calls.get(request)
            if pending is None:
                if len(self._forecast_calls) >= 10000:
                    raise AttemptError("forecast_session_limit")
                self._forecast_calls[request] = Future()
        if pending is not None:
            values, meta = pending.result()
            return values, {**meta, "execution_mode": "cached"}
        future = self._forecast_calls[request]
        try:
            values, latency, meta = self._execute(Route(request.provider, request.model), "forecast",
                                                   "PredictionAnalyst", request, single_attempt=True)
            mode = expected_mode
            meta.update(execution_mode=mode, origin_utc=request.origin.isoformat(),
                        available_at=(request.origin + timedelta(milliseconds=latency)).isoformat())
            future.set_result((values, dict(meta)))
            return values, meta
        except BaseException as exc:
            future.set_exception(exc)
            raise

    def embed(self, provider_id: str, context: dict) -> EmbeddingResult:
        profile = self.config.providers[provider_id]
        return self._execute(Route(provider_id, profile.default_model), "embedding",
                             "SemanticMemory", self._approved_input(context))[0]

    def decide(self, provider_id: str, context: dict) -> DecisionResult:
        profile = self.config.providers[provider_id]
        return self._execute(Route(provider_id, profile.default_model), "decision",
                             "ResearchDecision", self._approved_input(context))[0]

    def usage_report(self):
        with self._lock:
            return {
                "session": self._session.snapshot(self.config.limits),
                "providers": {p: u.snapshot(self.config.providers[p].limits) for p, u in self._provider.items()},
                "subscription_attempts": {
                    p.id: self._subscription.get(p.origin, 0) for p in self.config.providers.values()
                    if p.origin in self._subscription_caps
                },
                "subscriptions": {
                    p.id: {
                        "local_attempts": self._subscription.get(p.origin, 0),
                        "local_remaining_requests": self._subscription_caps[p.origin] - self._subscription.get(p.origin, 0),
                        "provider_report": deepcopy(self._provider_usage.get(
                            (p.origin, p.api_key_env_var), (0, {"status": "not-checked", "meters": None})
                        )[1]),
                        "automatic_paid_overages": False,
                    } for p in self.config.providers.values() if p.origin in self._subscription_caps
                },
                "events": [dict(event) for event in self._events],
                "availability": {p: sorted(models) for p, models in self._available.items()},
            }
