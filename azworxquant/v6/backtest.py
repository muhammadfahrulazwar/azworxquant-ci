"""Run the XAU/USD fixture through the pinned NautilusTrader simulator."""
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
from importlib.metadata import version
from collections.abc import Callable
import json
import os
from pathlib import Path
import sys

from azworxquant.v6.admission import require_research_source
from azworxquant.v6.assumptions import Assumptions
from azworxquant.v6.candles import CandleAggregator, ClosedBar, TIMEFRAMES
from azworxquant.v6.quotes import SPEC, fixture_ns, parse_fixture
from azworxquant.v6.scalping import (
    COOLDOWN, MAX_HOLD, SIGNAL_TTL, START_CASH, STOP,
    EmaCross, RiskPolicy, structure_signal,
)
from azworxquant.v6.smoke import PIN, require
from azworxquant.v6.structure import MarketStructure

FIXTURE = Path(__file__).resolve().parents[2] / "fixtures/synthetic_xauusd_mission01.csv"


def run(
    strategy_name: str, *, kill_switch: bool = False, raw: bytes | None = None,
    on_closed_bar: Callable[[ClosedBar], None] | None = None,
) -> dict:
    require(os.getenv("AQ_MODE", "paper") == "paper", "paper mode required")
    if strategy_name not in {"S0", "S1"}:
        raise ValueError("expected S0 or S1")
    require(version("nautilus_trader") == PIN, "unreviewed engine version")
    return _run(strategy_name, kill_switch, raw, on_closed_bar, rc10=False)


def _run(strategy_name, kill_switch, raw, on_closed_bar, *, rc10: bool, on_fill=None, dataset=None, assumptions=None, on_equity=None) -> dict:
    if dataset is not None:
        for kind in {quote.source for quote in dataset}:
            require_research_source(kind)
    config_values = assumptions or Assumptions()
    if config_values.settlement == "native-exact" and not rc10:
        raise ValueError("native-exact settlement requires RC10")
    fee, slip, quantity = config_values.fee, config_values.slippage, config_values.quantity
    latency = timedelta(milliseconds=config_values.latency_ms)
    instrument_fees = {}
    if rc10:
        from nautilus_trader.backtest import BacktestEngine
        from nautilus_trader.config import BacktestEngineConfig
        from nautilus_trader.execution import (
            BestPriceFillModel, FixedFeeModel, OneTickSlippageFillModel, StaticLatencyModel,
        )
        from nautilus_trader.model import (
            AccountType, Currency, CurrencyPair, InstrumentId, Money, OmsType,
            OrderSide, Price, Quantity, QuoteTick as EngineQuote, Symbol, Venue,
        )
        from nautilus_trader.trading import Strategy

        USD, XAU = Currency.from_str("USD"), Currency.from_str("XAU")
        config = BacktestEngineConfig(bypass_logging=True, run_analysis=False)
        venue_options = {"latency_model": StaticLatencyModel(),
                         "fill_model": (OneTickSlippageFillModel if config_values.slippage_ticks
                                        else BestPriceFillModel)(random_seed=42)}
    else:
        from nautilus_trader.backtest.engine import BacktestEngine
        from nautilus_trader.backtest.models import FillModel, FixedFeeModel, LatencyModel
        from nautilus_trader.config import BacktestEngineConfig, LoggingConfig
        from nautilus_trader.model.currencies import USD, XAU
        from nautilus_trader.model.data import QuoteTick as EngineQuote
        from nautilus_trader.model.enums import AccountType, OmsType, OrderSide
        from nautilus_trader.model.identifiers import InstrumentId, Symbol, Venue
        from nautilus_trader.model.instruments import CurrencyPair
        from nautilus_trader.model.objects import Money, Price, Quantity
        from nautilus_trader.trading.strategy import Strategy

        instrument_fees = {"maker_fee": Decimal(0), "taker_fee": Decimal(0)}
        config = BacktestEngineConfig(logging=LoggingConfig(log_level="ERROR"))
        venue_options = {"latency_model": LatencyModel(base_latency_nanos=0),
                         "fill_model": FillModel(prob_slippage=1.0, random_seed=42)}

    ticks = dataset if dataset is not None else parse_fixture(FIXTURE.read_bytes() if raw is None else raw)
    if dataset is None:
        require(ticks[0].event_utc.date() == ticks[-1].event_utc.date(), "one UTC fixture day required")
    venue = Venue("V6SIM")
    instrument_id = InstrumentId.from_str(SPEC.instrument_id)
    unit = Quantity.from_str(format(quantity, "f"))
    increment = Price.from_str(format(config_values.price_tick, "f"))
    instrument = CurrencyPair(
        instrument_id=instrument_id, raw_symbol=Symbol("XAU/USD"),
        base_currency=XAU, quote_currency=USD, price_precision=config_values.price_precision, size_precision=max(0, -config_values.quantity_step.as_tuple().exponent),
        price_increment=increment, size_increment=Quantity.from_str(format(config_values.quantity_step, "f")),
        min_quantity=unit, max_quantity=unit, ts_event=0, ts_init=0,
        **instrument_fees,
    )

    def is_engine_flat(portfolio):
        return portfolio.is_net_flat(instrument_id) if rc10 else portfolio.is_flat(instrument_id)

    class ReplayStrategy(Strategy):
        def __init__(self) -> None:
            super().__init__()
            self.feed = iter(ticks)
            self.aggregator = CandleAggregator(source=ticks[0].source, require_full_open=dataset is not None)
            self.ema = EmaCross()
            self.structure = MarketStructure(1, order_blocks=True) if strategy_name == "S2" else None
            self.policy = RiskPolicy(
                kill_switch=kill_switch, quantity=quantity, fee=fee, slippage=slip,
                max_spread=config_values.max_spread, max_loss=config_values.max_loss,
                max_drawdown=config_values.max_drawdown, max_notional=config_values.max_notional,
                max_trade_risk=config_values.max_trade_risk,
            )
            self.cash = START_CASH
            self.entries = 0
            self.entry = None
            self.last_exit = None
            self.pending = None
            self.submitted = None
            self.execution_failed = False
            self.callback_error = None
            self.fills = []
            self.orders = []
            self.bar_counts = dict.fromkeys(TIMEFRAMES, 0)
            self.ticks_seen = 0
            self.drawdown = Decimal(0)

        def on_start(self) -> None:
            if rc10:
                self.subscribe_quotes(instrument_id)
            else:
                self.subscribe_quote_ticks(instrument_id)

        def mark(self, bid: Decimal) -> Decimal:
            equity = self.cash if self.entry is None else self.cash + (bid - slip) * quantity - fee
            self.policy.observe(equity)
            self.drawdown = max(self.drawdown, self.policy.peak - equity)
            return equity

        def on_quote(self, tick: EngineQuote) -> None:
            self.on_quote_tick(tick)

        def on_quote_tick(self, tick: EngineQuote) -> None:
            if self.callback_error is not None:
                return
            try:
                self.process_quote(tick)
            except Exception as error:
                # RC10 can log Python callback errors and continue its event loop.
                self.callback_error = error

        def process_quote(self, tick: EngineQuote) -> None:
            quote = next(self.feed)
            require(
                tick.ts_event == tick.ts_init == fixture_ns(quote)
                and tick.bid_price.precision == tick.ask_price.precision == config_values.price_precision
                and tick.bid_price.as_decimal() == quote.bid
                and tick.ask_price.as_decimal() == quote.ask,
                "engine quote order or precision mismatch",
            )
            self.ticks_seen += 1
            equity = self.mark(quote.bid)
            bars = self.aggregator.add(quote)
            for bar in bars:
                self.bar_counts[bar.minutes] += 1
                if on_closed_bar is not None:
                    on_closed_bar(bar)
            if on_equity is not None:
                on_equity(quote, equity, self.drawdown, self.entry is not None)
            if strategy_name == "S0" or self.execution_failed:
                return
            if self.structure is None:
                signal = self.ema.signal(bars)
                signal_source = "ema"
            else:
                signal_source = "structure"
                signal = None
                for bar in bars:
                    if bar.minutes == 1:
                        signal = structure_signal(self.structure, bar)
            if self.entry is not None:
                entry_time, entry_price = self.entry
                reason = None
                if self.policy.halted:
                    reason = "risk_halted"
                elif quote.bid <= entry_price - STOP:
                    reason = "stop"
                elif quote.event_utc - entry_time >= MAX_HOLD:
                    reason = "time_exit"
                elif signal == "exit":
                    reason = f"{signal_source}_exit"
                if reason and self.pending is None and self.submitted is None:
                    self.propose("SELL", reason, quote)
            elif signal == "entry" and self.pending is None and self.submitted is None:
                self.propose("BUY", f"{signal_source}_entry", quote)
            if self.pending is not None:
                self.advance(quote)

        def propose(self, side, reason, quote) -> None:
            order = {
                "side": side, "reason": reason, "signal_sequence": quote.sequence,
                "signal_utc": quote.event_utc.isoformat(), "status": "pending",
            }
            self.orders.append(order)
            self.pending = (quote.event_utc, order)

        def advance(self, quote) -> None:
            signal_time, order = self.pending
            elapsed = quote.event_utc - signal_time
            if elapsed < latency:
                return
            self.pending = None
            if order["side"] == "BUY":
                cooling = self.last_exit is not None and quote.event_utc - self.last_exit < COOLDOWN
                reason = "expired_signal" if elapsed >= SIGNAL_TTL else self.policy.entry_denial(
                    quote, self.cash, self.entries, cooling,
                )
                if reason is not None:
                    order.update(status="denied", denial=reason)
                    return
                require(self.entry is None and is_engine_flat(self.portfolio), "entry must be flat")
                side = OrderSide.BUY
            else:
                require(self.entry is not None and self.portfolio.is_net_long(instrument_id), "no short")
                side = OrderSide.SELL
            order.update(status="submitted", quote_sequence=quote.sequence, quote_utc=quote.event_utc.isoformat())
            self.submitted = (quote, order)
            self.submit_order(self.order_factory.market(instrument_id, side, unit))

        def on_order_filled(self, event) -> None:
            try:
                self.record_fill(event)
            except Exception as error:
                if self.callback_error is None:
                    self.callback_error = error

        def record_fill(self, event) -> None:
            require(self.submitted is not None, "duplicate or untracked fill")
            quote, order = self.submitted
            price = event.last_px.as_decimal()
            commission = event.commission.as_decimal()
            buy = order["side"] == "BUY"
            expected = quote.ask + slip if buy else quote.bid - slip
            require(
                event.order_side.name == order["side"] and event.ts_event == fixture_ns(quote)
                and price == expected and event.last_qty.as_decimal() == quantity and commission == fee,
                f"execution parity mismatch: expected {expected}, got {price}",
            )
            gross = price if buy else -price
            self.cash -= gross * quantity + commission
            require(self.cash >= 0, "negative virtual cash")
            self.entry = (quote.event_utc, price) if buy else None
            if buy:
                self.entries += 1
            else:
                self.last_exit = quote.event_utc
            order["status"] = "filled"
            self.fills.append({
                "side": order["side"], "price": str(price), "fee": str(commission),
                "spread": str(quote.spread), "quote_sequence": quote.sequence, "utc": order["quote_utc"],
            })
            if on_fill is not None:
                on_fill(self.fills[-1].copy(), self.cash, not buy)
            self.submitted = None
            equity = self.mark(quote.bid)
            if on_equity is not None:
                on_equity(quote, equity, self.drawdown, self.entry is not None)

        def on_order_rejected(self, event) -> None:
            self.record_no_fill("engine_rejected")

        def on_order_denied(self, event) -> None:
            self.record_no_fill("engine_denied")

        def on_order_canceled(self, event) -> None:
            self.record_no_fill("engine_canceled")

        def record_no_fill(self, reason: str) -> None:
            require(self.submitted is not None, "untracked order completion")
            _, order = self.submitted
            order.update(status="no_fill", denial=reason)
            self.submitted = None
            self.policy.halted = True
            self.execution_failed = True

    engine = BacktestEngine(config)
    strategy = ReplayStrategy()
    try:
        engine.add_venue(
            venue=venue, oms_type=OmsType.NETTING, account_type=AccountType.CASH,
            base_currency=None, starting_balances=[Money(START_CASH, USD)], allow_cash_borrowing=False,
            routing=False, bar_execution=False, trade_execution=False,
            fee_model=FixedFeeModel(Money(fee, USD)), **venue_options,
        )
        engine.add_instrument(instrument)
        # One synthetic unit per side. This fixture contains no depth observations.
        engine.add_data([
            EngineQuote(instrument_id, Price.from_str(str(t.bid)), Price.from_str(str(t.ask)),
                        unit, unit, fixture_ns(t), fixture_ns(t))
            for t in ticks
        ])
        engine.add_strategy(strategy)
        engine.run()
        if strategy.callback_error is not None:
            raise strategy.callback_error
        require(engine.list_venues() == [venue] and strategy.ticks_seen == len(ticks), "incomplete replay")
        require(strategy.submitted is None, "unresolved engine order")
        if strategy.pending is not None:
            strategy.pending[1].update(status="no_fill", denial="end_of_fixture")
        account = engine.cache.account_for_venue(venue)
        engine_cash = account.balance_total(USD).as_decimal()
        is_flat = strategy.entry is None
        require(engine_cash == strategy.cash and is_engine_flat(engine.portfolio) == is_flat,
                "cash or position parity mismatch")
        equity = strategy.mark(ticks[-1].bid)
        return {
            "engine": version("nautilus_trader"), "strategy": strategy_name, "synthetic": ticks[0].source != "authorized-historical",
            "fixture_sha256": ticks[0].source_sha256, "quotes": len(ticks),
            "bars": {f"M{tf}": strategy.bar_counts[tf] for tf in reversed(TIMEFRAMES)},
            "model": {
                "commission_usd": str(fee), "slippage_usd": str(slip),
                "latency_ms": config_values.latency_ms,
                "native_latency_ms": 0, "seed": 42, "quantity_oz": str(quantity) if dataset is not None else 1,
                **({"settlement": config_values.settlement} if dataset is not None else {}),
            },
            "fills": strategy.fills, "orders": strategy.orders,
            "cash_usd": str(engine_cash), "net_equity_usd": str(equity),
            "net_pnl_usd": str(equity - START_CASH), "max_drawdown_usd": str(strategy.drawdown),
            "flat": is_flat, "risk_halted": strategy.policy.halted,
        }
    finally:
        engine.dispose()


def main() -> None:
    def offline(event, _args):
        if event in {"socket.connect", "socket.getaddrinfo"}:
            raise RuntimeError("network forbidden during fixture backtest")

    sys.addaudithook(offline)
    for name in ("S0", "S1"):
        first = run(name)
        require(first == run(name), "non-deterministic result")
        encoded = json.dumps(first, sort_keys=True, separators=(",", ":"))
        print(encoded)
        print(f"{name} replay_sha256={sha256(encoded.encode()).hexdigest()}")


if __name__ == "__main__":
    main()
