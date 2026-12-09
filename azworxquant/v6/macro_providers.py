"""Provider-neutral normalization with deny-by-default network and data rights."""
from dataclasses import dataclass, field
from datetime import date, datetime
from importlib.util import find_spec
from pathlib import Path
from typing import Literal, Protocol
import json
import re

from azworxquant.market_data.core import checksum
from azworxquant.v6.macro import INDICATORS, Release, fixture_rows, utc

FRED_ENDPOINT = "https://api.stlouisfed.org/fred/series/observations"
FRED_RIGHTS = "https://fred.stlouisfed.org/legal/"
BLS_SERIES = "CUSR0000SA0"
BLS_ENDPOINT = "https://api.bls.gov/publicAPI/v2/timeseries/data/" + BLS_SERIES
BLS_RIGHTS = "https://www.bls.gov/bls/linksite.htm"
MAX_EXPORT = 256 * 1024
MAX_OBSERVATIONS = 1000


@dataclass(frozen=True)
class ProviderProfile:
    id: str
    adapter: Literal["fixture", "fred-export", "bls-public"]
    datasets: tuple[str, ...]
    endpoint: str | None
    authentication: Literal["none", "api-key"]
    credential_env: str | None = field(repr=False)
    rate_per_minute: int = 0
    request_budget: int = 0
    rights_reference: str = ""
    retain: bool = False
    redistribute: bool = False

    def __post_init__(self):
        if not isinstance(self.id, str) or not re.fullmatch(r"[a-z0-9-]{1,40}", self.id):
            raise ValueError("invalid macro provider ID")
        if (not isinstance(self.datasets, (tuple, list)) or not self.datasets
                or any(not isinstance(key, str) or key not in INDICATORS for key in self.datasets)
                or len(set(self.datasets)) != len(self.datasets)):
            raise ValueError("invalid macro datasets")
        object.__setattr__(self, "datasets", tuple(self.datasets))
        if (self.adapter not in ("fixture", "fred-export", "bls-public")
                or (self.endpoint, self.authentication) != {
                    "fixture": (None, "none"), "fred-export": (FRED_ENDPOINT, "api-key"),
                    "bls-public": (BLS_ENDPOINT, "none")
                }[self.adapter]):
            raise ValueError("unapproved macro provider endpoint or authentication")
        if (self.credential_env is not None and (self.authentication != "api-key"
                or not isinstance(self.credential_env, str)
                or not re.fullmatch(r"AZWORX_MACRO_[A-Z0-9_]+", self.credential_env))):
            raise ValueError("invalid macro credential reference")
        if (type(self.rate_per_minute) is not int or type(self.request_budget) is not int
                or (self.rate_per_minute, self.request_budget) != ((0, 2) if self.adapter == "bls-public" else (0, 0))):
            raise ValueError("macro network unavailable")
        if (type(self.retain) is not bool or type(self.redistribute) is not bool or self.redistribute
                or self.rights_reference != {"fixture": "repository synthetic fixture", "fred-export": FRED_RIGHTS,
                                             "bls-public": BLS_RIGHTS}[self.adapter]
                or (self.adapter == "bls-public" and self.datasets != ("CPIAUCSL",))):
            raise ValueError("invalid macro data rights")

    def public(self):
        return {"id": self.id, "adapter": self.adapter, "datasets": self.datasets,
                "authentication": self.authentication, "endpoint": self.endpoint,
                "request_budget": self.request_budget, "rate_per_minute": self.rate_per_minute,
                "rights_reference": self.rights_reference, "retain": self.retain,
                "redistribute": self.redistribute, "credential_reference_configured": bool(self.credential_env),
                "availability": {"fixture": "synthetic", "fred-export": "offline-export",
                                 "bls-public": "operator-acquisition"}[self.adapter],
                "publication_precision": "UTC timestamp" if self.adapter == "fixture" else "unknown",
                "revision_support": {"fixture": "timestamped vintages", "fred-export": "date labels only",
                                     "bls-public": "acquisition snapshots"}[self.adapter]}


class MacroProvider(Protocol):
    profile: ProviderProfile

    def observations(self, indicator: str) -> tuple[Release, ...]: ...


class FixtureProvider:
    profile = ProviderProfile("fixture", "fixture", tuple(INDICATORS), None, "none", None,
                              rights_reference="repository synthetic fixture", retain=True)

    def observations(self, indicator):
        if indicator not in self.profile.datasets:
            raise ValueError("unsupported macro dataset")
        return tuple(row for row in fixture_rows() if row.indicator == indicator and row.partition == "development")


class FredExportProvider:
    """Normalize a rights-cleared local FRED observations response. Performs zero requests."""

    def __init__(self, profile: ProviderProfile, path: Path, *, indicator: str, acquired: datetime):
        if profile.adapter != "fred-export" or not profile.retain:
            raise ValueError("macro provider retention approval required")
        if indicator not in profile.datasets:
            raise ValueError("unsupported macro dataset")
        self.profile = profile
        self._indicator = indicator
        self._acquired = utc(acquired)
        with path.open("rb") as stream:
            raw = stream.read(MAX_EXPORT + 1)
        if len(raw) > MAX_EXPORT:
            raise ValueError("macro export size exceeded")
        self._digest = checksum(raw)
        body = json.loads(raw)
        if not isinstance(body, dict) or not isinstance(body.get("observations"), list):
            raise ValueError("invalid FRED observations export")
        self._rows = body["observations"]
        if len(self._rows) > MAX_OBSERVATIONS:
            raise ValueError("macro export row budget exceeded")

    def observations(self, indicator):
        if indicator != self._indicator:
            raise ValueError("export series binding mismatch")
        rows = []
        for item in self._rows:
            raw = item["value"]
            start = item["realtime_start"]
            end = item["realtime_end"]
            if not all(isinstance(x, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", x) for x in (start, end)):
                raise ValueError("invalid FRED vintage dates")
            if date.fromisoformat(start) > date.fromisoformat(end):
                raise ValueError("invalid FRED vintage range")
            rows.append(Release(
                provider=self.profile.id, indicator=indicator, period=item["date"],
                vintage=f"{start}.{end}.{self._digest[:16]}",
                acquired=self._acquired, source=f"{INDICATORS[indicator].source}#{self._digest}",
                status="unavailable" if raw == "." else "published", actual=None if raw == "." else raw,
            ))
        return tuple(rows)


def load_profiles(path: Path):
    with path.open("rb") as stream:
        raw = stream.read(8193)
    if len(raw) > 8192:
        raise ValueError("macro configuration size exceeded")
    configs = json.loads(raw)
    if not isinstance(configs, list) or len(configs) > 8:
        raise ValueError("invalid macro provider count")
    profiles = tuple(ProviderProfile(**row) for row in configs)
    ids = {profile.id for profile in profiles}
    if len(ids) != len(profiles) or ids & {"fixture", "openbb"}:
        raise ValueError("duplicate or reserved macro provider ID")
    return profiles


def provider_status(profiles=()):
    return [FixtureProvider.profile.public(), *(profile.public() for profile in profiles),
            {"id": "openbb", "availability": "deferred",
             "optional_package_present": find_spec("openbb_core") is not None,
             "request_budget": 0}]
