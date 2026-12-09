"""Market structure computed from consecutive closed bars in one timeframe."""
from collections import deque
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from azworxquant.v6.candles import ClosedBar


@dataclass(frozen=True)
class StructureEvent:
    kind: str
    direction: str
    minutes: int
    origin: datetime
    available_at: datetime
    lower: Decimal
    upper: Decimal


class MarketStructure:
    """Confirm pivots after a right-hand bar and consume each level on its first break."""

    def __init__(self, minutes: int, *, order_blocks: bool = False) -> None:
        self.minutes = minutes
        self._order_blocks = order_blocks
        self._opposite: dict[str, ClosedBar] = {}
        self._bars: deque[ClosedBar] = deque(maxlen=3)
        self._resistance: ClosedBar | None = None
        self._support: ClosedBar | None = None
        self._trend: str | None = None

    def add(self, bar: ClosedBar) -> tuple[StructureEvent, ...]:
        if bar.minutes != self.minutes or bar.available_at < bar.end:
            raise ValueError("expected a confirmed bar of the configured timeframe")
        if self._bars:
            previous = self._bars[-1]
            if (bar.start < previous.end or bar.available_at < previous.available_at
                    or bar.source_sha256 != previous.source_sha256):
                raise ValueError("expected an ordered stream from one source")
            if bar.start != previous.end:
                self._bars.clear()
                self._opposite.clear()
                self._resistance = self._support = None
                self._trend = None

        events = []
        for pivot, direction in ((self._resistance, "up"), (self._support, "down")):
            if pivot is None:
                continue
            rising = direction == "up"
            level = pivot.high if rising else pivot.low
            breached = bar.high > level if rising else bar.low < level
            if not breached:
                continue
            closed_through = bar.close > level if rising else bar.close < level
            if closed_through:
                kind = "choch" if self._trend and self._trend != direction else "bos"
                self._trend = direction
                if rising:
                    self._resistance = None
                else:
                    self._support = None
                block = self._opposite.get(direction)
                if self._order_blocks and block is not None and block.start >= pivot.start:
                    events.append(StructureEvent(
                        "order_block", direction, self.minutes, block.start, bar.available_at,
                        block.low, block.high,
                    ))
            else:
                kind = "sweep"
            events.append(StructureEvent(
                kind, direction, self.minutes, pivot.start, bar.available_at, level, level,
            ))

        if self._order_blocks and bar.close != bar.open:
            self._opposite["down" if bar.close > bar.open else "up"] = bar
        self._bars.append(bar)
        if len(self._bars) < 3:
            return tuple(events)
        left, middle, right = self._bars
        if middle.high > max(left.high, right.high):
            self._resistance = middle
            events.append(StructureEvent(
                "pivot", "up", self.minutes, middle.start, right.available_at,
                middle.high, middle.high,
            ))
        if middle.low < min(left.low, right.low):
            self._support = middle
            events.append(StructureEvent(
                "pivot", "down", self.minutes, middle.start, right.available_at,
                middle.low, middle.low,
            ))

        if middle.close > middle.open and left.high < right.low:
            events.append(StructureEvent(
                "fvg", "up", self.minutes, middle.start, right.available_at, left.high, right.low,
            ))
        if middle.close < middle.open and right.high < left.low:
            events.append(StructureEvent(
                "fvg", "down", self.minutes, middle.start, right.available_at, right.high, left.low,
            ))
        return tuple(events)
