"""Causal UTC aggregation for a single, ordered fixture quote stream."""
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from azworxquant.v6.quotes import QuoteTick, SPEC

TIMEFRAMES = (15, 5, 1)
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


@dataclass(frozen=True)
class ClosedBar:
    minutes: int
    start: datetime
    end: datetime
    available_at: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    ticks: int
    source_sha256: str


class CandleAggregator:
    def __init__(self, *, source="synthetic-fixture", require_full_open=False) -> None:
        self._source = source
        self._require_full_open = require_full_open
        self._first = None
        self._building: dict[int, ClosedBar] = {}
        self._last: QuoteTick | None = None

    def add(self, quote: QuoteTick) -> tuple[ClosedBar, ...]:
        stamp = quote.event_utc
        if stamp.utcoffset() != timedelta(0) or quote.instrument_id != SPEC.instrument_id:
            raise ValueError("expected UTC quote for the fixture instrument")
        if (quote.source != self._source or not quote.bid.is_finite()
                or not quote.ask.is_finite() or not 0 < quote.bid <= quote.ask):
            raise ValueError("invalid bid/ask quote source or prices")
        if self._last and (
            stamp < self._last.event_utc or quote.sequence <= self._last.sequence
            or quote.source_sha256 != self._last.source_sha256
        ):
            raise ValueError("quotes must come from one ordered dataset")
        self._first = self._first or stamp
        self._last = quote
        price = quote.bid
        closed = []
        for minutes in TIMEFRAMES:
            width = timedelta(minutes=minutes)
            start = EPOCH + ((stamp - EPOCH) // width) * width
            bar = self._building.get(minutes)
            if bar is None or start != bar.start:
                if bar is not None and (not self._require_full_open or bar.start >= self._first):
                    closed.append(replace(bar, available_at=stamp))
                self._building[minutes] = ClosedBar(
                    minutes, start, start + width, stamp,
                    price, price, price, price, 1, quote.source_sha256,
                )
            else:
                self._building[minutes] = replace(
                    bar, high=max(bar.high, price), low=min(bar.low, price),
                    close=price, ticks=bar.ticks + 1,
                )
        return tuple(closed)
