"""Offline synthetic XAU/USD quote boundary; no market-data acquisition."""
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from hashlib import sha256
import re


@dataclass(frozen=True)
class InstrumentSpec:
    instrument_id: str = "XAU/USD.V6SIM"
    price_tick: Decimal = Decimal("0.01")
    quantity_step: Decimal = Decimal("1")
    multiplier: Decimal = Decimal("1")
    product: str = "synthetic spot proxy, one troy ounce per unit"
    calendar: str = "fixture-only; no broker session calendar approved"


SPEC = InstrumentSpec()
EST = timezone(timedelta(hours=-5))


@dataclass(frozen=True)
class QuoteTick:
    event_utc: datetime
    bid: Decimal
    ask: Decimal
    sequence: int
    source_sha256: str
    instrument_id: str = SPEC.instrument_id
    source: str = "synthetic-fixture"

    @property
    def spread(self) -> Decimal:
        return self.ask - self.bid


def parse_fixture(raw: bytes) -> tuple[QuoteTick, ...]:
    """Parse representative HistData-shaped synthetic rows (fixed EST, milliseconds).

    Not a real-data authorization boundary. Preserves all rows, including equal timestamps.
    """
    digest = sha256(raw).hexdigest()
    ticks = []
    for i, line in enumerate(raw.decode("ascii").splitlines(), 1):
        fields = line.split(",")
        if len(fields) != 4 or not re.fullmatch(r"[0-9]{8} [0-9]{9}", fields[0]):
            raise ValueError(f"invalid row {i}")
        if not all(re.fullmatch(r"[0-9]+\.[0-9]{2}", p) for p in fields[1:3]):
            raise ValueError(f"invalid price precision at row {i}")
        if fields[3] != "0":
            raise ValueError("fixture volume must be zero; depth is not observed")
        stamp = datetime.strptime(fields[0], "%Y%m%d %H%M%S%f").replace(tzinfo=EST)
        stamp = stamp.astimezone(timezone.utc)
        bid, ask = map(Decimal, fields[1:3])
        if bid <= 0 or ask < bid:
            raise ValueError(f"invalid bid/ask at row {i}")
        if ticks and stamp < ticks[-1].event_utc:
            raise ValueError(f"non-monotonic time at row {i}")
        ticks.append(QuoteTick(stamp, bid, ask, i, digest))
    if not ticks:
        raise ValueError("empty fixture")
    return tuple(ticks)


def fixture_ns(tick: QuoteTick) -> int:
    delta = tick.event_utc - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (delta.days * 86400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1000
