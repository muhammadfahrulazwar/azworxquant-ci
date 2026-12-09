"""NautilusTrader v1 fixture spike, not a trading strategy or live connector."""
from decimal import Decimal
from hashlib import sha256
from importlib.metadata import version
import json
import os
from pathlib import Path
import sys

from azworxquant.v6.quotes import SPEC, fixture_ns, parse_fixture

PIN = "1.231.0"
LATENCY_NS = 100_000_000
FIXTURE = Path(__file__).resolve().parents[2] / "fixtures/synthetic_xauusd_ticks.csv"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def run_once():
    require(os.getenv("AQ_MODE", "paper") == "paper", "paper mode required")
    require(version("nautilus_trader") == PIN, "unreviewed engine version")
    from nautilus_trader.backtest.engine import BacktestEngine
    from nautilus_trader.backtest.models import FillModel, FixedFeeModel, LatencyModel
    from nautilus_trader.config import BacktestEngineConfig, LoggingConfig
    from nautilus_trader.model.currencies import USD, XAU
    from nautilus_trader.model.data import QuoteTick
    from nautilus_trader.model.enums import AccountType, OmsType, OrderSide
    from nautilus_trader.model.identifiers import InstrumentId, Symbol, Venue
    from nautilus_trader.model.instruments import CurrencyPair
    from nautilus_trader.model.objects import Money, Price, Quantity
    from nautilus_trader.trading.strategy import Strategy

    raw = FIXTURE.read_bytes()
    ticks = parse_fixture(raw)
    require(len(ticks) == 5, "unexpected fixture length")
    venue = Venue("V6SIM")
    instrument_id = InstrumentId.from_str(SPEC.instrument_id)
    instrument = CurrencyPair(
        instrument_id=instrument_id, raw_symbol=Symbol("XAU/USD"),
        base_currency=XAU, quote_currency=USD, price_precision=2, size_precision=0,
        price_increment=Price.from_str("0.01"), size_increment=Quantity.from_str("1"),
        lot_size=Quantity.from_str("1"), min_quantity=Quantity.from_str("1"),
        max_quantity=Quantity.from_str("1"), ts_event=0, ts_init=0,
        maker_fee=Decimal(0), taker_fee=Decimal(0),
    )
    engine = BacktestEngine(config=BacktestEngineConfig(logging=LoggingConfig(log_level="ERROR")))

    class FixtureStrategy(Strategy):
        def __init__(self):
            super().__init__()
            self.count = 0
            self.signal_ns = None
            self.fills = []
            self.signals = []
            self.submissions = []

        def on_start(self):
            self.subscribe_quote_ticks(instrument_id)

        def on_quote_tick(self, tick):
            self.count += 1
            if self.count in (1, 3):
                self.signal_ns = tick.ts_event
                self.signals.append(tick.ts_event)
            if self.count in (2, 4):
                require(tick.ts_event - self.signal_ns >= LATENCY_NS, "same-event fill forbidden")
                side = OrderSide.BUY if self.count == 2 else OrderSide.SELL
                if side == OrderSide.BUY:
                    require(self.portfolio.is_flat(instrument_id), "entry must be flat")
                else:
                    require(self.portfolio.is_net_long(instrument_id) and len(self.fills) == 1, "no short")
                self.submissions.append(tick.ts_event)
                self.submit_order(self.order_factory.market(instrument_id, side, Quantity.from_str("1")))

        def on_order_filled(self, event):
            self.fills.append((event.order_side.name, str(event.last_px.as_decimal()),
                               str(event.last_qty.as_decimal()), str(event.commission.as_decimal()),
                               event.ts_event))

    strategy = FixtureStrategy()
    try:
        engine.add_venue(venue=venue, oms_type=OmsType.NETTING, account_type=AccountType.CASH,
                         base_currency=None, starting_balances=[Money(10000, USD)],
                         allow_cash_borrowing=False, routing=False, bar_execution=False,
                         trade_execution=False, fill_model=FillModel(prob_slippage=0.0, random_seed=42),
                         fee_model=FixedFeeModel(Money(0.25, USD)),
                         latency_model=LatencyModel(base_latency_nanos=0))
        engine.add_instrument(instrument)
        # A synthetic size of one, not observed liquidity. No depth/queue claim.
        engine.add_data([QuoteTick(instrument_id, Price.from_str(str(t.bid)), Price.from_str(str(t.ask)),
                                   Quantity.from_str("1"), Quantity.from_str("1"), fixture_ns(t), fixture_ns(t))
                         for t in ticks])
        engine.add_strategy(strategy)
        engine.run()
        require(engine.list_venues() == [venue], "unexpected venue")
        require(strategy.count == 5, "unexpected tick dispatch count")
        require(len(strategy.fills) == 2 and len(strategy.submissions) == 2, "round trip did not fill")
        buy, sell = strategy.fills
        require([buy[0], sell[0]] == ["BUY", "SELL"], "wrong order side")
        require(Decimal(buy[1]) == ticks[1].ask and Decimal(sell[1]) == ticks[3].bid, "quote-side mismatch")
        require(all(Decimal(f[2]) == 1 and Decimal(f[3]) == Decimal("0.25") for f in strategy.fills), "size/fee mismatch")
        require([buy[4], sell[4]] == strategy.submissions, "unexpected execution time")
        require(all(s - p >= LATENCY_NS for s, p in zip(strategy.submissions, strategy.signals)), "latency mismatch")
        expected = Decimal(10000) + ticks[3].bid - ticks[1].ask - Decimal("0.50")
        account = engine.cache.account_for_venue(venue)
        balance = account.balance_total(USD).as_decimal()
        require(balance == expected and engine.portfolio.is_flat(instrument_id), "cash/position parity mismatch")
        return {"engine": PIN, "fixture_sha256": sha256(raw).hexdigest(), "synthetic": True,
                "latency_ns": LATENCY_NS, "engine_latency_ns": 0, "fee_per_order_usd": "0.25",
                "fills": strategy.fills, "signal_ns": strategy.signals,
                "submission_ns": strategy.submissions, "final_cash_usd": str(balance),
                "expected_cash_usd": str(expected), "flat": True, "seed": 42}
    finally:
        engine.dispose()


def main():
    # Blocks Python socket connections; not a native-code sandbox.
    def offline(event, _args):
        if event in ("socket.connect", "socket.getaddrinfo"):
            raise RuntimeError("network forbidden during fixture smoke")
    sys.addaudithook(offline)
    first = run_once()
    second = run_once()
    require(first == second, "non-deterministic normalized replay")
    encoded = json.dumps(first, sort_keys=True, separators=(",", ":"))
    print(encoded)
    print("normalized_replay_sha256=" + sha256(encoded.encode()).hexdigest())
    print("deterministic_repeat=PASS")


if __name__ == "__main__":
    main()
