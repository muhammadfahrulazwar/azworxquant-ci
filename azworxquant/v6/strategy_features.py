"""Causal closed-bar features and a research-only strategy registry."""
from collections import deque
from dataclasses import dataclass, asdict
from decimal import Decimal, localcontext
from datetime import timedelta

from azworxquant.v6.scalping import EmaCross, SIGNAL_TTL, structure_signal
from azworxquant.v6.structure import MarketStructure

LOOKBACKS = (3, 5, 8)
DIPS = (12, 20, 30)
MINUTE = timedelta(minutes=1)


@dataclass(frozen=True)
class Feature:
    inputs: str
    window: str
    warmup: str
    unit: str
    availability: str = "first quote that closes M1; UTC"
    missing: str = "null on gap or warmup; no forward fill"
    representation: str = "Decimal"


FEATURES = {
    "return_1": Feature("consecutive M1 bid closes", "1 minute", "2 closed bars", "fraction"),
    "mean_distance": Feature("M1 bid closes", "3, 5 or 8 bars", "chosen lookback", "USD/oz"),
    "range_mean": Feature("closed M1 high and low bids", "3 bars", "3 closed bars", "USD/oz"),
    "spread": Feature("decision quote bid and ask", "one quote", "none", "USD/oz"),
    "ema_context": Feature("existing EmaCross M1/M5/M15", "EMA(2,4) + context", "4 M1 and M15",
                           "entry/exit", missing="existing EMA warm-up and TTL", representation="enum or null"),
    "structure": Feature("existing MarketStructure M1 BOS/CHoCH", "causal pivots", "confirmed pivots",
                         "direction", missing="no confirmed event", representation="enum or null"),
}
STRATEGIES = {
    "S0": ("Cash baseline", (), "baseline"),
    "S1": ("EMA long/flat baseline", ("ema_context",), "baseline"),
    "S2": ("Market structure", ("structure",), "research-only"),
    "S3": ("Mean reversion", ("mean_distance",), "research-only"),
}
OPTIONAL_FEATURES = ("range_mean", "return_1", "spread")


def registry():
    return {
        "strategies": [
            {"id": key, "version": "1", "name": name, "features": list(features), "status": status,
             "engine": "stdlib-reference-lab-v1", "risk_policy": "fixed XAU/USD long/flat",
             "instrument": "XAU/USD.V6SIM", "frequency": "M1", "causal": True,
             "parameters": {"lookback": list(LOOKBACKS), "dip_cents": list(DIPS)} if key == "S3" else {},
             "reproducibility": "deterministic closed bars, versioned fixture and engine"}
            for key, (name, features, status) in STRATEGIES.items()
        ],
        "features": [{"id": key, **asdict(feature)} for key, feature in FEATURES.items()],
        "optional_features": list(OPTIONAL_FEATURES),
    }


class FeatureStream:
    def __init__(self, lookback):
        if type(lookback) is not int or lookback not in LOOKBACKS:
            raise ValueError("unknown lookback")
        self.lookback = lookback
        self.bars = deque(maxlen=max(lookback, 3))

    def add(self, bar, quote):
        if bar.minutes != 1 or not bar.end <= bar.available_at == quote.event_utc:
            raise ValueError("feature requires a closed M1 decision bar")
        if self.bars and bar.start < self.bars[-1].end:
            raise ValueError("nonmonotonic feature window")
        if ((self.bars and bar.start != self.bars[-1].end)
                or bar.available_at - bar.end >= SIGNAL_TTL):
            self.bars.clear()
        if bar.available_at - bar.end < SIGNAL_TTL:
            self.bars.append(bar)
        with localcontext() as ctx:
            ctx.prec = 28
            return {
                "available_at": quote.event_utc,
                "spread": quote.spread,
                "return_1": bar.close / self.bars[-2].close - 1 if len(self.bars) >= 2 else None,
                "mean_distance": bar.close - sum(b.close for b in self.bars) / self.lookback
                if len(self.bars) >= self.lookback else None,
                "range_mean": sum(b.high - b.low for b in list(self.bars)[-3:]) / 3
                if len(self.bars) >= 3 else None,
            }


class LabSignals:
    """Adapter for the existing signals plus one bounded mean-reversion rule."""

    def __init__(self, strategy, lookback=3, dip_cents=12, optional=()):
        if strategy not in STRATEGIES or type(dip_cents) is not int or dip_cents not in DIPS:
            raise ValueError("unsupported strategy")
        self.strategy = strategy
        self.ema = EmaCross() if strategy == "S1" else None
        self.structure = MarketStructure(1, order_blocks=True) if strategy == "S2" else None
        self.stream = FeatureStream(lookback)
        self.dip = Decimal(dip_cents).scaleb(-2)
        self.optional = optional

    def on_quote(self, bars, quote):
        minute = next((bar for bar in bars if bar.minutes == 1), None)
        if self.ema is not None:
            signal = self.ema.signal(bars)
        else:
            signal = None
        if minute is None:
            return signal, None
        row = self.stream.add(minute, quote)
        if self.structure is not None:
            signal = structure_signal(self.structure, minute)
        if self.strategy == "S3" and row["mean_distance"] is not None:
            if row["mean_distance"] >= 0:
                signal = "exit"
            elif row["mean_distance"] <= -self.dip:
                if "range_mean" not in self.optional or (
                    row["range_mean"] is not None and row["range_mean"] <= Decimal("0.80")
                ):
                    signal = "entry"
        return signal, row
