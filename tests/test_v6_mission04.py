from contextlib import closing
from datetime import datetime, timezone, timedelta
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from azworxquant.market_data.core import checksum
from azworxquant.v6.backtest import FIXTURE
from azworxquant.v6.historical import compare
from azworxquant.v6.ledger import encode
from azworxquant.v6.prediction import evaluate
from azworxquant.v6.tick_import import read_verified, validate
from test_v6_mission03 import has_rc10

SPLIT = "2026-01-05T14:30:00Z"


def imported(root, raw):
    digest = checksum(raw)
    path = root / digest
    path.mkdir()
    manifest = {
        "provider": "fixture", "feed": "test", "instrument_spec_ref": "fixture",
        "rights_ref": "fixture", "approved_by": "test", "symbol": "XAU/USD",
        "rights_scope": "local-research-and-retention", "sha256": digest,
        "data_kind": "synthetic-vendor", "format": "histdata-est", "price_precision": 2,
        "session_start_utc": "2026-01-05T14:00:00Z",
        "session_end_utc": "2026-01-05T15:00:00Z",
    }
    manifest["validation"] = validate(raw, manifest)
    (path / "ticks.csv").write_bytes(raw)
    (path / "manifest.json").write_text(encode(manifest))
    return path


class DatasetTests(unittest.TestCase):
    def test_rechecks_hash_and_source_rights(self):
        raw = FIXTURE.read_bytes()
        with TemporaryDirectory() as tmp:
            path = imported(Path(tmp), raw)
            manifest, ticks = read_verified(path)
            self.assertEqual(ticks[0].source, "synthetic-vendor")
            manifest["rights_ref"] = ""
            (path / "manifest.json").write_text(encode(manifest))
            with self.assertRaisesRegex(ValueError, "rights_ref"):
                read_verified(path)
            manifest["rights_ref"] = "fixture"
            (path / "manifest.json").write_text(encode(manifest))
            (path / "ticks.csv").write_bytes(raw + b"\n")
            with self.assertRaisesRegex(ValueError, "mismatched"):
                read_verified(path)


@unittest.skipUnless(has_rc10(), "isolated RC10 environment required")
class HistoricalTests(unittest.TestCase):
    def test_split_sensitivity_and_replay(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = imported(root, FIXTURE.read_bytes())
            db = root / "runs.db"
            with self.assertRaisesRegex(ValueError, "sealed plan"):
                compare(db, path, SPLIT, holdout=True)
            first = compare(db, path, SPLIT)
            self.assertEqual(first, compare(db, path, SPLIT))
            self.assertEqual(len(first), 12)
            self.assertEqual(len(compare(db, path, SPLIT, holdout=True)), 3)
            with self.assertRaisesRegex(ValueError, "sealed plan"):
                compare(db, path, "2026-01-05T14:29:00Z", holdout=True)
            with self.assertRaisesRegex(ValueError, "source gap"):
                compare(db, path, SPLIT, max_gap_seconds=1)
            with closing(sqlite3.connect(db)) as conn:
                runs = conn.execute("SELECT manifest, evidence FROM simulation_run").fetchall()
            for manifest, evidence in runs:
                manifest, evidence = json.loads(manifest), json.loads(evidence)
                self.assertTrue(evidence["replay"]["synthetic"])
                self.assertTrue(manifest["code_sha256"])
                partition = manifest["partition"]
                self.assertTrue(all((point["utc"] >= SPLIT.replace("Z", "+00:00"))
                                    == (partition == "holdout") for point in evidence["equity"]))


class PredictionTests(unittest.TestCase):
    def test_forecaster_sees_prefix_and_baseline_reconciles_target(self):
        start = datetime(2026, 1, 5, tzinfo=timezone.utc)
        bars = [{"start": (start + timedelta(minutes=i)).isoformat(), "close": str(i + 10),
                 "available_at": (start + timedelta(minutes=i + 1)).isoformat()} for i in range(5)]
        seen = []

        def predictor(context, horizon):
            seen.append(context.copy())
            return [context[-1]] * horizon

        with closing(sqlite3.connect(":memory:")) as db:
            evaluate(bars[:3], db, "test", predictor, window=3)
            self.assertIsNone(db.execute("SELECT outcome FROM predictions").fetchone()[0])
            evaluate(bars, db, "test", predictor, window=3)
            self.assertEqual(seen, [[10, 11, 12], [11, 12, 13], [12, 13, 14]])
            self.assertEqual(db.execute("SELECT count(outcome) FROM predictions").fetchone()[0], 2)
