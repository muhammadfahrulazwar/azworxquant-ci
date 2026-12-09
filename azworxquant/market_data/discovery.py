"""Non-admitting discovery harness. No network implementation or persistent output."""
from dataclasses import dataclass
from datetime import timedelta
import os

from .core import DataError, GateBlocked, HOUR, MAX_BYTES, PayloadError, TransportError, decode, hour, utc


@dataclass(frozen=True)
class DiscoveryResult:
    source: str
    status: int
    row_count: int
    field_names: tuple
    timestamp_types: tuple


class FixtureDiscovery:
    """One invocation per instance, one closed hour; no retry, no RawStore.
    Injected transport MUST be a fixture. Result contains no prices or raw bytes.
    """
    def __init__(self, transport, clock):
        self._transport = transport
        self._clock = clock
        self._used = False

    def probe(self, start):
        if os.environ.get("AQ_MODE", "paper") != "paper":
            raise GateBlocked("Non-paper discovery forbidden")
        if self._used:
            raise GateBlocked("Discovery request budget exhausted")
        start = hour(start)
        end = start+HOUR
        if end > utc(self._clock()):
            raise DataError("Discovery requires a closed hour")
        self._used = True
        params = {"symbol":"BTCIDR", "tf":"60", "from":int(start.timestamp()), "to":int(end.timestamp())}
        try:
            response = self._transport(params)
        except (OSError, TimeoutError) as exc:
            raise TransportError("Fixture discovery failed; no retry") from exc
        if response.status != 200:
            return DiscoveryResult("synthetic", response.status, 0, (), ())
        if not isinstance(response.body, bytes) or len(response.body)>MAX_BYTES:
            raise PayloadError("Invalid discovery size")
        rows = decode(response.body)
        if not isinstance(rows, list) or len(rows)>2 or any(not isinstance(row, dict) for row in rows):
            raise PayloadError("Unexpected discovery shape")
        return DiscoveryResult("synthetic", 200, len(rows),
                               tuple(sorted({k for row in rows for k in row})),
                               tuple(sorted({type(row.get("Time")).__name__ for row in rows})))


def probe_public(*args, **kwargs):
    """Separate future authorization gate; cannot invoke fixture or archival path."""
    raise GateBlocked("Written discovery permission and audited real transport required")
