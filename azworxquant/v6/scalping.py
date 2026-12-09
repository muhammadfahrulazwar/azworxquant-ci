"""Closed-bar strategy and independent admission policy for fixture replay."""
from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal

from azworxquant.v6.candles import ClosedBar
from azworxquant.v6.quotes import QuoteTick

START_CASH = Decimal("10000")
FEE = Decimal("0.25")
SLIPPAGE = Decimal("0.01")
STOP = Decimal("1.00")
MAX_HOLD = timedelta(minutes=4)
SIGNAL_TTL = timedelta(seconds=3)
LATENCY = timedelta(milliseconds=100)
COOLDOWN = timedelta(minutes=1)


class EmaCross:
    """EMA(2, 4) on closed M1 bids, using closed M5 and M15 trend context."""

    def __init__(self) -> None:
        self.bars: dict[int, ClosedBar] = {}
        self.count = 0
        self.fast = self.slow = Decimal(0)

    def signal(self, bars: tuple[ClosedBar, ...]) -> str | None:
        self.bars.update((bar.minutes, bar) for bar in bars)
        if not bars or bars[-1].minutes != 1:
            return None
        bar = bars[-1]
        if bar.available_at - bar.end >= SIGNAL_TTL:
            self.count = 0
            return None
        if self.count == 0:
            self.fast = self.slow = bar.close
        previous = self.fast - self.slow
        self.fast += (bar.close - self.fast) * (Decimal(2) / 3)
        self.slow += (bar.close - self.slow) * Decimal("0.4")
        self.count += 1
        if self.count < 4:
            return None
        if previous >= 0 and self.fast < self.slow:
            return "exit"
        if previous <= 0 and self.fast > self.slow and all(
            15 in self.bars and minutes in self.bars
            and timedelta(0) <= bar.end - self.bars[minutes].end < timedelta(minutes=minutes)
            and self.bars[minutes].close >= self.bars[15].open
            for minutes in (5, 15)
        ):
            return "entry"
        return None


def structure_signal(structure, bar: ClosedBar) -> str | None:
    """Existing S2 BOS/CHoCH rule on a causally available M1 bar."""
    signal = None
    for event in structure.add(bar):
        if event.kind in {"bos", "choch"} and bar.available_at - bar.end < SIGNAL_TTL:
            signal = "entry" if event.direction == "up" else "exit"
    return signal


@dataclass
class RiskPolicy:
    """Explicit fixed-size and loss limits for a single synthetic session."""

    kill_switch: bool = False
    halted: bool = False
    peak: Decimal = START_CASH

    max_spread: Decimal = Decimal("0.40")
    max_notional: Decimal = Decimal("2500.00")
    max_loss: Decimal = Decimal("5.00")
    max_drawdown: Decimal = Decimal("6.00")
    max_trade_risk: Decimal = Decimal("2.00")
    max_entries = 4

    quantity: Decimal = Decimal(1)
    fee: Decimal = FEE
    slippage: Decimal = SLIPPAGE

    def observe(self, equity: Decimal) -> None:
        self.peak = max(self.peak, equity)
        self.halted |= (
            self.kill_switch or START_CASH - equity >= self.max_loss
            or self.peak - equity >= self.max_drawdown
        )

    def entry_denial(
        self, quote: QuoteTick, cash: Decimal, entries: int, cooling_down: bool,
    ) -> str | None:
        if self.halted or self.kill_switch:
            return "risk_halted"
        if quote.spread > self.max_spread:
            return "spread_limit"
        if (quote.spread + STOP + 2 * self.slippage) * self.quantity + 2 * self.fee > self.max_trade_risk:
            return "trade_risk_limit"
        notional = (quote.ask + self.slippage) * self.quantity
        if notional > self.max_notional or notional + self.fee > cash:
            return "notional_or_cash_limit"
        if entries >= self.max_entries or cooling_down:
            return "entry_rate_limit"
        return None
