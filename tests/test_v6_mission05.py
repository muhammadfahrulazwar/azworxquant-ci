import json
import sqlite3
import unittest

from azworxquant.v6.council import evaluate
from azworxquant.v6.prediction import evaluate as forecast


class CouncilTests(unittest.TestCase):
    def test_frozen_policy(self):
        def result(pnl, drawdown, synthetic=False):
            return {"replay": {"synthetic": synthetic, "strategy": "S0"}, "metrics": {
                "closed_trades": 30, "net_pnl_usd": pnl, "drawdown_usd": drawdown,
            }, "equity": [{"utc": f"2026-01-{day:02d}"} for day in range(1, 21)]}

        incumbent = result("0", "2")
        self.assertEqual(evaluate(incumbent, result("2", "1", True))[0], "unvalidated")
        self.assertEqual(evaluate(incumbent, result("2", "3"))[0], "rejected")
        self.assertEqual(evaluate(incumbent, result("2", "1"))[0], "review-only")

    def test_custom_prediction_identity_and_tamper_rejection(self):
        bars = [{"start":"2026-01-05T14:00:00+00:00","available_at":"2026-01-05T14:01:00+00:00","close":"1"},
                {"start":"2026-01-05T14:01:00+00:00","available_at":"2026-01-05T14:02:00+00:00","close":"2"}]
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)

        def custom(context, horizon):
            return [context[-1]] * horizon

        forecast(bars, db, "test", custom, window=2)
        self.assertEqual(json.loads(db.execute("SELECT forecast FROM predictions").fetchone()[0])["model"],
                         "custom-unverified")
        db.execute("UPDATE predictions SET forecast='{}'")
        with self.assertRaisesRegex(ValueError, "integrity"):
            forecast(bars, db, "test", custom, window=2)
