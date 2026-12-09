"""Execution sensitivity profile for the standard-library synthetic reference."""
from collections import Counter
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from time import perf_counter

from azworxquant.v6.assumptions import Assumptions
from azworxquant.v6.candles import CandleAggregator
from azworxquant.v6.scalping import COOLDOWN, MAX_HOLD, SIGNAL_TTL, START_CASH, STOP, RiskPolicy
from azworxquant.v6.strategy_features import LabSignals

SCENARIOS = ("base", "wide-spread", "high-fees", "latency", "missing-quotes", "adverse", "risk-stop")
CENT = Decimal("0.01")


def execution_inputs(ticks, scenario):
    assumptions = Assumptions()
    if scenario == "wide-spread":
        ticks = tuple(replace(q, ask=q.bid + 3 * q.spread) for q in ticks)
    elif scenario == "high-fees":
        assumptions = replace(assumptions, fee=2 * assumptions.fee)
    elif scenario == "latency":
        assumptions = replace(assumptions, latency_ms=1250)
    elif scenario == "missing-quotes":
        ticks = tuple(q for q in ticks if q.event_utc.minute not in (18, 19, 43))
    elif scenario == "adverse":
        ticks = tuple(replace(q, bid=q.bid + CENT * (34 if q.event_utc.second == 0 else -34),
                              ask=q.ask + CENT * (34 if q.event_utc.second == 0 else -34))
                      if q.event_utc.microsecond == 150000 or q.event_utc.second == 30 else q
                      for q in ticks)
    return ticks, assumptions


def replay_lab(ticks, strategy, parameters, features, scenario, deadline):
    """Reuse the existing signals, aggregator and independent RiskPolicy on fixture quotes."""
    if scenario not in SCENARIOS or not ticks:
        raise ValueError("unknown execution scenario or empty session")
    ticks, assumptions = execution_inputs(ticks, scenario)
    policy = RiskPolicy(kill_switch=scenario == "risk-stop", fee=assumptions.fee,
                        slippage=assumptions.slippage)
    aggregator = CandleAggregator(require_full_open=True)
    signals = LabSignals(strategy, optional=features, **parameters)
    cash = START_CASH
    position = pending = last_exit = None
    entries = exposed = delayed = 0
    peak = START_CASH
    drawdown = Decimal(0)
    realized = []
    gross_closed = Decimal(0)
    fees = spread = slippage = turnover = Decimal(0)
    denials = Counter()
    curve = []
    fills = []
    feature_keys = (*features, "mean_distance") if strategy == "S3" else features
    feature_counts = Counter()
    latest_features = None
    processed = 0.0
    latency = timedelta(milliseconds=assumptions.latency_ms)

    for quote in ticks:
        if perf_counter() > deadline:
            raise TimeoutError("strategy batch time budget exceeded")
        stamp = quote.event_utc
        if position:
            exposed += 1
        marked = cash + (quote.bid - policy.slippage - policy.fee if position else 0)
        policy.observe(marked)
        start = perf_counter()
        bars = aggregator.add(quote)
        signal, feature = signals.on_quote(bars, quote)
        processed += perf_counter() - start
        if feature is not None:
            feature_counts.update(key for key in feature_keys if feature[key] is None)
            latest_features = {"available_at": stamp.isoformat(), "values": {
                key: None if feature[key] is None else str(feature[key]) for key in feature_keys
            }}
        if pending is not None:
            side, submitted, seq = pending
            elapsed = stamp - submitted
            if quote.sequence > seq and elapsed >= latency:
                pending = None
                cooling = last_exit is not None and stamp - last_exit < COOLDOWN
                denial = None
                if side == "BUY":
                    denial = ("expired_signal" if elapsed >= SIGNAL_TTL else
                              policy.entry_denial(quote, cash, entries, cooling))
                if denial:
                    denials[denial] += 1
                else:
                    delayed += int(elapsed > latency)
                    price = quote.ask + policy.slippage if side == "BUY" else quote.bid - policy.slippage
                    fees += policy.fee
                    spread += quote.spread / 2
                    slippage += policy.slippage
                    turnover += price
                    fills.append({"side": side, "signal_utc": submitted.isoformat(), "utc": stamp.isoformat(),
                                  "price": str(price), "fee": str(policy.fee), "quote_sequence": quote.sequence})
                    if side == "BUY":
                        position = (stamp, price)
                        entries += 1
                        cash -= price + policy.fee
                    else:
                        gross_closed += price - position[1]
                        realized.append(price - position[1] - 2 * policy.fee)
                        cash += price - policy.fee
                        last_exit = stamp
                        position = None

        marked = cash + (quote.bid - policy.slippage - policy.fee if position else 0)
        policy.observe(marked)
        if pending is None:
            if position and (policy.halted or quote.bid <= position[1] - STOP or
                             stamp - position[0] >= MAX_HOLD or signal == "exit"):
                pending = ("SELL", stamp, quote.sequence)
            elif position is None and signal == "entry":
                pending = ("BUY", stamp, quote.sequence)
        peak = max(peak, marked)
        drawdown = max(drawdown, peak - marked)
        if feature is not None or quote is ticks[-1]:
            curve.append({"utc": stamp.isoformat(), "equity": str(marked), "drawdown": str(peak - marked)})

    wins = [value for value in realized if value > 0]
    losses = [value for value in realized if value < 0]
    net = marked - START_CASH
    return {
        "assumptions": {"fee_per_side_usd": str(policy.fee), "slippage_per_side_usd": str(policy.slippage),
                        "latency_ms": assumptions.latency_ms, "scenario": scenario,
                        "quantity_oz": 1, "terminal_mark": "bid less modeled slip and exit fee"},
        "metrics": {
            "net_pnl_usd": str(net), "gross_closed_pnl_usd": str(gross_closed),
            "realized_net_pnl_usd": str(sum(realized, Decimal(0))),
            "return_fraction": str(net / START_CASH), "drawdown_usd": str(drawdown),
            "fees_usd": str(fees), "spread_half_cost_usd": str(spread), "slippage_usd": str(slippage),
            "turnover_usd": str(turnover), "closed_trades": len(realized), "entries": entries,
            "win_rate": str(Decimal(len(wins)) / len(realized)) if realized else None,
            "average_gain_usd": str(sum(wins) / len(wins)) if wins else None,
            "average_loss_usd": str(sum(losses) / len(losses)) if losses else None,
            "profit_factor": str(sum(wins) / -sum(losses)) if losses else None,
            "quote_exposure_fraction": str(Decimal(exposed) / len(ticks)),
            "open_position": position is not None, "pending_at_close": pending is not None,
            "risk_denials": dict(denials), "delayed_fills": delayed, "quote_count": len(ticks),
        },
        "fills": fills, "equity": curve, "missing_features": dict(feature_counts),
        "latest_features": latest_features,
    }, processed
