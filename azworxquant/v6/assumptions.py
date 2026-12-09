"""Bounded parameters for offline XAU/USD research."""
from dataclasses import dataclass
from decimal import Decimal

from azworxquant.v6.scalping import FEE


@dataclass(frozen=True)
class Assumptions:
    price_precision: int = 2
    quantity: Decimal = Decimal("1")
    quantity_step: Decimal = Decimal("1")
    fee: Decimal = FEE
    slippage_ticks: int = 1
    latency_ms: int = 100
    max_spread: Decimal = Decimal("0.40")
    max_loss: Decimal = Decimal("5.00")
    max_drawdown: Decimal = Decimal("6.00")
    max_notional: Decimal = Decimal("2500.00")
    max_trade_risk: Decimal = Decimal("2.00")
    settlement: str = "exact-cent"

    def __post_init__(self):
        if (type(self.price_precision) is not int or not 1 <= self.price_precision <= 6
                or type(self.slippage_ticks) is not int or self.slippage_ticks not in {0, 1}
                or type(self.latency_ms) is not int or not 0 <= self.latency_ms <= 60_000):
            raise ValueError("invalid price precision, slippage or latency")
        for value in (self.quantity, self.quantity_step, self.fee, self.max_spread,
                      self.max_loss, self.max_drawdown, self.max_notional, self.max_trade_risk):
            if not isinstance(value, Decimal) or not value.is_finite() or not 0 <= value <= 1_000_000:
                raise ValueError("invalid decimal research assumption")
        if self.settlement not in {"exact-cent", "native-exact"}:
            raise ValueError("unsupported settlement policy")
        if (not 0 < self.quantity_step <= self.quantity
                or self.quantity % self.quantity_step
                or self.quantity_step.as_tuple().exponent < -6
                or self.quantity.as_tuple().exponent < -6
                or self.fee % Decimal("0.01")
                or (self.settlement == "exact-cent"
                    and self.price_tick * self.quantity % Decimal("0.01"))):
            raise ValueError("quantity, tick and commission must settle to exact USD cents")

    @property
    def price_tick(self):
        return Decimal(1).scaleb(-self.price_precision)

    @property
    def slippage(self):
        return self.price_tick * self.slippage_ticks
