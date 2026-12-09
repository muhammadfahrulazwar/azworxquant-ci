import sqlite3
import unittest
from types import SimpleNamespace

from azworxquant.v6.backtest import _run
from azworxquant.v6.ledger import Ledger, read_completed
from azworxquant.v6.prediction import evaluate, verified_predictions
from azworxquant.v6.tick_import import normalize, verify_approval
from azworxquant.market_data.core import checksum
from azworxquant.v6.ledger import encode


class AdmissionTests(unittest.TestCase):
    def test_historical_block_before_engine(self):
        with self.assertRaisesRegex(ValueError, "security gate"):
            _run("S0", False, None, None, rc10=True,
                 dataset=[SimpleNamespace(source="authorized-historical")])

    def test_explicit_kind_and_separate_rights_receipt(self):
        raw = b"20260105 090000000,2000.00,2000.20,0"
        manifest = dict(provider="test", feed="test", instrument_spec_ref="test",
                        rights_ref="test", approved_by="test", symbol="XAU/USD",
                        rights_scope="local-research-and-retention", sha256=checksum(raw),
                        session_start_utc="2026-01-05T14:00:00Z",
                        session_end_utc="2026-01-05T15:00:00Z",
                        format="histdata-est", price_precision=2)
        with self.assertRaisesRegex(ValueError, "classification"):
            normalize(raw, manifest)
        manifest["data_kind"] = "authorized-historical"
        with self.assertRaisesRegex(ValueError, "receipt"):
            verify_approval(manifest, None)
        receipt = encode(dict(manifest, permission_evidence="test", reviewed_at="2026-12-07")).encode()
        manifest["approval_sha256"] = checksum(receipt)
        verify_approval(manifest, receipt)
        with self.assertRaisesRegex(ValueError, "bind"):
            verify_approval(dict(manifest, feed="different"), receipt)


class EvidenceTests(unittest.TestCase):
    def test_simulation_mutation_is_rejected(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        ledger = Ledger(db, {"strategy":"S0"})
        ledger.complete({"fills":[], "flat":True, "cash_usd":"10000"}, [], [])
        read_completed(db, ledger.run_id)
        db.execute("UPDATE simulation_run SET evidence='{}'")
        with self.assertRaisesRegex(ValueError, "integrity"):
            read_completed(db, ledger.run_id)

    def test_prediction_outcome_mutation_is_rejected(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        bars = [
            {"start": f"2026-01-05T14:0{i}:00+00:00",
             "available_at": f"2026-01-05T14:0{i+1}:00+00:00", "close": str(i)}
            for i in range(3)
        ]
        evaluate(bars, db, "run", None, window=2)
        self.assertTrue(any(outcome for _,_,outcome in verified_predictions(db,"run")))
        db.execute("UPDATE predictions SET outcome='{}' WHERE outcome IS NOT NULL")
        with self.assertRaisesRegex(ValueError, "integrity"):
            list(verified_predictions(db,"run"))

    def test_candidate_row_must_match_experiment(self):
        from azworxquant.v6.council import verified_experiments

        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.execute("CREATE TABLE experiments(id,evidence)")
        db.execute("CREATE TABLE candidates(id,strategy,status,rollback_reference)")
        payload = encode({"propose":{"strategy_candidate":"S2","status":"unvalidated"},
                          "validate":{"rollback_reference":"S0-run"}})
        key = checksum(payload.encode())
        db.execute("INSERT INTO experiments VALUES (?,?)", (key,payload))
        db.execute("INSERT INTO candidates VALUES (?,?,?,?)", (key,"S2","unvalidated","S0-run"))
        self.assertEqual(len(list(verified_experiments(db))),1)
        db.execute("UPDATE candidates SET status='review-only'")
        with self.assertRaisesRegex(ValueError, "registry integrity"):
            list(verified_experiments(db))

    def test_cash_baseline_and_minimum_sample(self):
        from azworxquant.v6.council import evaluate

        days = [{"utc": f"2026-01-{day:02d}"} for day in range(1,21)]
        a = {"replay":{"strategy":"S0","synthetic":False}, "equity":days,
             "metrics":{"closed_trades":0,"net_pnl_usd":"0","drawdown_usd":"0"}}
        b = {"replay":{"strategy":"S2","synthetic":False}, "equity":days,
             "metrics":{"closed_trades":29,"net_pnl_usd":"5","drawdown_usd":"0"}}
        self.assertEqual(evaluate(a,b)[0], "unvalidated")
        b["metrics"]["closed_trades"] = 30
        self.assertEqual(evaluate(a,b)[0], "review-only")
        b["equity"] = days[:19]
        self.assertEqual(evaluate(a,b)[0], "unvalidated")
