"""Typed, authenticated macro projections mounted inside the Research Terminal."""
from dataclasses import asdict
from datetime import datetime, timezone
from typing import Annotated, Literal
import sqlite3

from fastapi import Query
from fastapi.responses import JSONResponse
from pydantic import AwareDatetime, BaseModel, Field, field_validator

from azworxquant.v6.learning import OfflineRuleCouncilProvider
from azworxquant.v6.macro import (DEMO_AS_OF, FIXTURE_SHA256, INDICATORS, SCHEMA,
                                 analyst_evidence, snapshot, utc, verified_fixture_as_of)
from azworxquant.v6.macro_providers import provider_status


class MacroQuery(BaseModel):
    model_config = {"extra": "forbid"}
    as_of: AwareDatetime = DEMO_AS_OF

    @field_validator("as_of", mode="before")
    @classmethod
    def explicit_timestamp(cls, value):
        try:
            return utc(value)
        except (TypeError, ValueError, OverflowError):
            raise ValueError("explicit ISO-8601 timestamp offset required") from None


class PublicMacroQuery(MacroQuery):
    as_of: AwareDatetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class IndicatorView(BaseModel):
    id: str
    title: str
    category: str
    institution: str
    frequency: str
    adjustment: str
    unit: str
    country: str
    upstream: str
    access: str
    timestamps: str
    missing: str
    publication: str
    revisions: str
    stale_days: int
    source: str


class ReleaseView(BaseModel):
    release_id: str
    country: str
    institution: str
    indicator: str
    provider: str
    vintage: str
    status: Literal["scheduled", "published", "revised", "unavailable"]
    kind: Literal["synthetic", "observed"]
    partition: Literal["development"]
    period: str
    source: str
    acquired: datetime
    scheduled: datetime | None
    published: datetime | None
    availability: datetime | None
    actual: str | None
    previous: str | None
    revised_previous: str | None
    consensus: str | None
    consensus_source: str | None
    consensus_at: datetime | None
    publication_verified: bool
    delayed: bool
    point_in_time: bool


class LatestView(ReleaseView):
    age_seconds: float
    stale: bool


class FeatureView(BaseModel):
    indicator: str
    name: str
    value: str
    unit: str
    formula: str
    inputs: list[str]


class ProviderView(BaseModel):
    id: str
    availability: Literal["synthetic", "offline-export", "deferred", "operator-acquisition"]
    request_budget: int
    datasets: tuple[str, ...] = ()
    authentication: str | None = None
    adapter: str | None = None
    endpoint: str | None = None
    rate_per_minute: int = 0
    rights_reference: str | None = None
    retain: bool = False
    redistribute: bool = False
    credential_reference_configured: bool = False
    publication_precision: str | None = None
    revision_support: str | None = None
    optional_package_present: bool | None = None


class Capabilities(BaseModel):
    schema_version: int
    fixture_sha256: str
    demo_as_of: AwareDatetime
    scope: Literal["development"]
    source: Literal["synthetic"]
    live_acquisition: Literal[False]
    live_inference: Literal[False]
    providers: list[ProviderView]


class Summary(BaseModel):
    as_of: AwareDatetime
    partition: Literal["development"]
    status: Literal["unavailable", "reduced-evidence", "available"]
    observations: dict[str, LatestView]
    features: list[FeatureView]
    missing: list[str]
    stale: list[str]
    completeness: dict[str, int]
    calendar: list[ReleaseView]
    history: list[ReleaseView]
    interpretation: None
    analyst_summary: str
    mock_interpretation: str | None


def mount_macro(app, ledger, profiles, public_path):
    @app.get("/api/v1/macro/public")
    def observed(query: Annotated[PublicMacroQuery, Query()]):
        from azworxquant.v6.macro_bls import analyst_context, public_snapshot

        try:
            view = public_snapshot(public_path, query.as_of)
            return {**view, "analyst": analyst_context(view, descriptive=True)}
        except (ValueError, OSError, sqlite3.Error, LookupError, TypeError):
            return JSONResponse({"error": "artifact_integrity_failed"}, status_code=409)


    @app.get("/api/v1/macro/events")
    def events(query: Annotated[PublicMacroQuery, Query()]):
        from azworxquant.v6.economic_events import calendar
        from azworxquant.v6.market_captures import event_eligibility
        from azworxquant.v6.macro_bls import public_snapshot

        try:
            view = public_snapshot(public_path, query.as_of)
            return {"as_of": view["as_of"], "next": view["next_scheduled"], "events": calendar(view),
                    "freshness": view["freshness"],
                    "historical_analysis": "unavailable",
                    "market_event_admission": event_eligibility({"kind": "historical-candles"}, {"kind": "observed"})}
        except (ValueError, OSError, sqlite3.Error, LookupError, TypeError):
            return JSONResponse({"error": "artifact_integrity_failed"}, status_code=409)

    @app.get("/api/v1/macro/event-research")
    def research(windows: Annotated[list[int] | None, Query(max_length=6)] = None):
        from azworxquant.v6 import research_evidence as aligned, strategy_lab
        from azworxquant.v6.economic_events import WINDOWS, synthetic_evidence

        _, sessions = strategy_lab.fixture()
        session = sessions[0]
        identity = aligned.Identity("economic-event-view", aligned.FINGERPRINT, "event-windows-v1",
                                    session.descriptor()["sha256"], session.end.isoformat())
        try:
            return synthetic_evidence(session, aligned.macro_report(identity)["payload"],
                                      identity.cutoff, WINDOWS if windows is None else tuple(windows))
        except ValueError:
            return JSONResponse({"error": "invalid_event_windows"}, status_code=422)

    @app.get("/api/v1/macro/capabilities")
    def capabilities() -> Capabilities:
        from azworxquant.v6.macro_bls import PROVIDER

        active_profiles = profiles if any(p.id == PROVIDER.id for p in profiles) else (*profiles, PROVIDER)
        return Capabilities(schema_version=SCHEMA, fixture_sha256=FIXTURE_SHA256, demo_as_of=DEMO_AS_OF,
                            scope="development", source="synthetic", live_acquisition=False,
                            live_inference=False, providers=provider_status(active_profiles))

    @app.get("/api/v1/macro/indicators")
    def indicators() -> list[IndicatorView]:
        return [IndicatorView(**asdict(item), source=item.source) for item in INDICATORS.values()]

    @app.get("/api/v1/macro/summary", response_model=Summary)
    def summary(query: Annotated[MacroQuery, Query()]):
        try:
            report = snapshot(verified_fixture_as_of(ledger, query.as_of), query.as_of)
        except (ValueError, OSError, sqlite3.Error, OverflowError):
            return JSONResponse({"error": "artifact_integrity_failed"}, status_code=409)
        evidence = analyst_evidence(report)
        opinion = OfflineRuleCouncilProvider().synthesize("MacroAnalyst", {
            "record": {"observe": {}}, "dev_evidence": {"macro": evidence},
        })
        return {**report, "analyst_summary": opinion["summary"],
                "mock_interpretation": ("Mock response: review release timing and stale yields before forming a hypothesis."
                                        if evidence["observations"] else None)}
