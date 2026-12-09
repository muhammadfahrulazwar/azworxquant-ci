from datetime import timedelta
from decimal import Decimal
from importlib.util import find_spec
import os
import unittest
from unittest.mock import patch

from azworxquant.v6.backtest import FIXTURE, run
from azworxquant.v6.candles import CandleAggregator
from azworxquant.v6.quotes import parse_fixture
from azworxquant.v6.scalping import RiskPolicy, START_CASH


def bars_for(ticks):
    candles = CandleAggregator()
    return tuple(bar for quote in ticks for bar in candles.add(quote))


class CandleTests(unittest.TestCase):
    def test_boundary_duplicate_time_and_gap(self):
        ticks = parse_fixture(
            b"20260105 090000000,2000.00,2000.20,0\n"
            b"20260105 090000000,2000.10,2000.20,0\n"
            b"20260105 090059999,1999.99,2000.20,0\n"
            b"20260105 090100000,2001.00,2001.20,0\n"
            b"20260105 091512000,2002.00,2002.20,0\n"
        )
        bars = bars_for(ticks)
        self.assertEqual([bar.minutes for bar in bars], [1, 15, 5, 1])
        first = bars[0]
        self.assertEqual(first.start.hour, 14)
        self.assertEqual(first.available_at, first.end)
        self.assertEqual(first.ticks, 3)
        self.assertEqual(
            (first.open, first.high, first.low, first.close),
            tuple(map(Decimal, ("2000.00", "2000.10", "1999.99", "1999.99"))),
        )
        self.assertEqual(bars[-1].available_at, ticks[-1].event_utc)
        self.assertGreater(bars[-1].available_at, bars[-1].end)
        for bar in bars[1:3]:
            self.assertEqual(bar.ticks, 4)
            self.assertEqual(bar.end - bar.start, timedelta(minutes=bar.minutes))
            self.assertEqual(bar.close, Decimal("2001.00"))

    def test_append_preserves_already_visible_candles(self):
        ticks = parse_fixture(FIXTURE.read_bytes())
        prefix = ticks[:65]
        self.assertEqual(bars_for(prefix), tuple(
            bar for bar in bars_for(ticks) if bar.available_at <= prefix[-1].event_utc
        ))

    def test_repeated_sequence_fails(self):
        quote = parse_fixture(FIXTURE.read_bytes())[0]
        agg = CandleAggregator()
        agg.add(quote)
        with self.assertRaises(ValueError):
            agg.add(quote)


class RiskTests(unittest.TestCase):
    def test_admission_and_sticky_loss_halt(self):
        quote = parse_fixture(FIXTURE.read_bytes())[0]
        risk = RiskPolicy()
        self.assertIsNone(risk.entry_denial(quote, START_CASH, 0, False))
        self.assertEqual(risk.entry_denial(quote, START_CASH, 4, False), "entry_rate_limit")
        self.assertEqual(risk.entry_denial(quote, START_CASH, 0, True), "entry_rate_limit")
        self.assertEqual(risk.entry_denial(quote, Decimal(1), 0, False), "notional_or_cash_limit")
        risk.observe(START_CASH - risk.max_loss)
        risk.observe(START_CASH)
        self.assertEqual(risk.entry_denial(quote, START_CASH, 0, False), "risk_halted")

    def test_non_paper_is_rejected_before_engine_loading(self):
        with patch.dict(os.environ, {"AQ_MODE": "live"}):
            with self.assertRaisesRegex(RuntimeError, "paper mode required"):
                run("S1")


@unittest.skipUnless(find_spec("nautilus_trader") or os.getenv("AQ_REQUIRE_V6_ENGINE") == "1",
                     "isolated NautilusTrader candidate not installed")
class EngineTests(unittest.TestCase):
    def test_control_and_round_trip(self):
        control = run("S0")
        self.assertEqual(control["fills"], [])
        self.assertEqual(Decimal(control["cash_usd"]), START_CASH)
        result = run("S1")
        self.assertEqual(result, run("S1"))
        self.assertEqual(result["bars"], {"M1": 31, "M5": 6, "M15": 2})
        self.assertEqual(len(result["fills"]), 2)
        self.assertTrue(result["flat"])
        self.assertEqual(result["cash_usd"], "9999.86")
        ticks = parse_fixture(FIXTURE.read_bytes())
        for fill, side, price, quote, signal in zip(
            result["fills"], ("BUY", "SELL"), ("2001.57", "2001.93"), (95, 112), (93, 111)
        ):
            self.assertEqual((fill["side"], fill["price"], fill["fee"], fill["quote_sequence"]),
                             (side, price, "0.25", quote))
            self.assertGreaterEqual(
                ticks[quote - 1].event_utc - ticks[signal - 1].event_utc,
                timedelta(milliseconds=100),
            )

    def test_risk_denies_entry_without_fill(self):
        result = run("S1", kill_switch=True)
        self.assertEqual(result["fills"], [])
        self.assertEqual(result["orders"][0]["denial"], "risk_halted")
        self.assertEqual(Decimal(result["cash_usd"]), START_CASH)

    def test_widened_spread_denies_entry(self):
        lines = FIXTURE.read_bytes().splitlines()
        lines[94] = b"20260105 092300150,2001.36,2001.96,0"
        result = run("S1", raw=b"\n".join(lines))
        self.assertEqual(result["orders"][0]["denial"], "spread_limit")
        self.assertEqual(result["fills"], [])

    def test_late_signal_is_not_filled(self):
        lines = FIXTURE.read_bytes().splitlines()
        result = run("S1", raw=b"\n".join(lines[:93] + lines[95:]))
        self.assertEqual(result["orders"][0]["denial"], "expired_signal")
        self.assertEqual(result["fills"], [])

    def test_stop_gaps_fill_on_later_bid_and_remain_halted(self):
        lines = FIXTURE.read_bytes().splitlines()
        lines[95] = b"20260105 092359900,1992.00,1992.20,0"
        lines[96] = b"20260105 092400000,1991.00,1991.20,0"
        result = run("S1", raw=b"\n".join(lines))
        self.assertEqual(result["orders"][1]["reason"], "risk_halted")
        self.assertEqual(result["fills"][1]["price"], "1990.99")
        self.assertTrue(result["risk_halted"])
        self.assertTrue(result["flat"])
        self.assertEqual(result["cash_usd"], "9988.92")


if __name__ == "__main__":
    unittest.main()
