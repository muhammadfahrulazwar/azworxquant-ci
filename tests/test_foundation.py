import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from azworxquant.config import load_config
from azworxquant.contracts import MarketBar
from azworxquant.replay import replay

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / 'fixtures/synthetic_btc_idr_1h.jsonl'
CONFIG = ROOT / 'configs/paper.toml'
ROWS = [json.loads(line) for line in FIXTURE.read_text().splitlines()]


class ContractTests(unittest.TestCase):
    def test_roundtrip(self):
        bar = MarketBar.from_wire(ROWS[0])
        self.assertEqual(bar, MarketBar.from_wire(bar.to_wire()))

    def test_identity_canonical_decimal(self):
        other = dict(ROWS[0], volume='00.125000', received_at='2026-01-01T01:00:03Z')
        self.assertEqual(MarketBar.from_wire(ROWS[0]).event_id, MarketBar.from_wire(other).event_id)

    def test_identity_changes_with_content(self):
        self.assertNotEqual(MarketBar.from_wire(ROWS[0]).event_id,
                            MarketBar.from_wire(dict(ROWS[0], volume='1')).event_id)

    def test_invalid_wire(self):
        for changes in [{'open': 1.0}, {'close': 'NaN'}, {'high': 'Infinity'}, {'volume': '-1'},
                        {'volume': '1e2'}, {'open': '0'}, {'low': '2000000000'}, {'high': '1'},
                        {'close_time': '2026-01-01T00:45:00Z'}, {'received_at': '2026-01-01T00:59:59Z'},
                        {'open_time': '2026-01-01T00:00:00+07:00'}, {'schema_version': '2.0'},
                        {'timeframe': '1m'}, {'symbol': 'ETH_IDR'}, {'source': 'unknown'}, {'extra': 1}]:
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                MarketBar.from_wire(dict(ROWS[0], **changes))

    def test_missing_field(self):
        row = dict(ROWS[0]); del row['volume']
        with self.assertRaises(ValueError):
            MarketBar.from_wire(row)

    def test_zero_volume_allowed(self):
        self.assertEqual(MarketBar.from_wire(dict(ROWS[0], volume='0')).volume, 0)


class ReplayTests(unittest.TestCase):
    def run_rows(self, rows):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / 'input.jsonl'
            path.write_text(''.join(json.dumps(row) + '\n' for row in rows))
            return replay(path)

    def test_reproducibility(self):
        a = replay(FIXTURE); b = replay(FIXTURE)
        self.assertEqual(a, b)
        self.assertEqual(a['bars'], 8)
        self.assertEqual(a['source'], 'synthetic')
        self.assertEqual(a['execution'], 'not_implemented')

    def test_dedup(self):
        duplicate = dict(ROWS[0], received_at='2026-01-01T01:00:03Z')
        a = self.run_rows([ROWS[0], duplicate, *ROWS[1:]])
        self.assertEqual(a['duplicates'], 1)
        self.assertEqual(a['data_hash'], replay(FIXTURE)['data_hash'])

    def test_gap(self):
        with self.assertRaisesRegex(ValueError, 'Gap'):
            self.run_rows([ROWS[0], ROWS[2]])

    def test_conflict(self):
        with self.assertRaisesRegex(ValueError, 'Conflicting'):
            self.run_rows([ROWS[0], dict(ROWS[0], volume='2')])

    def test_mixed_stream(self):
        with self.assertRaisesRegex(ValueError, 'Mixed'):
            self.run_rows([ROWS[0], dict(ROWS[1], source='indodax')])

    def test_out_of_order(self):
        with self.assertRaises(ValueError):
            self.run_rows([ROWS[1], ROWS[0]])

    def test_receipt_regression_after_duplicate(self):
        with self.assertRaisesRegex(ValueError, 'Receipt time regression'):
            self.run_rows([ROWS[0], dict(ROWS[0], received_at='2026-01-01T03:00:00Z'), ROWS[1]])

    def test_empty(self):
        with self.assertRaisesRegex(ValueError, 'Empty'):
            self.run_rows([])

    def test_duplicate_json_key(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / 'input.jsonl'; path.write_text('{"a":1,"a":2}\n')
            with self.assertRaisesRegex(ValueError, 'Duplicate JSON key'):
                replay(path)


class SafetyTests(unittest.TestCase):
    def test_paper(self):
        with patch.dict(os.environ, {'AQ_MODE': 'paper'}):
            self.assertEqual(load_config(CONFIG)['mode'], 'paper')

    def test_live_env_rejected(self):
        with patch.dict(os.environ, {'AQ_MODE': 'live'}), self.assertRaises(ValueError):
            load_config(CONFIG)

    def test_config_fails_closed(self):
        text = CONFIG.read_text()
        for a, b in [('mode = "paper"', 'mode = "live"'), ('leverage = 1', 'leverage = 2'),
                     ('leverage = 1', 'leverage = true'), ('allow_short = false', 'allow_short = true'),
                     ('llm_execution = false', 'llm_execution = true'), ('live_enabled = false', 'live_enabled = true'),
                     ('paid_services = false', 'paid_services = true'), ('mode = "paper"', 'mode = "paper"\napi_key = "dummy"')]:
            with self.subTest(b=b), tempfile.TemporaryDirectory() as d:
                path = Path(d) / 'bad.toml'; path.write_text(text.replace(a, b))
                with self.assertRaises(ValueError):
                    load_config(path)

    def test_cli_denies_live(self):
        result = subprocess.run([sys.executable, '-m', 'azworxquant', 'doctor'], cwd=ROOT,
                                env={**os.environ, 'AQ_MODE': 'live'}, capture_output=True, text=True)
        self.assertEqual(result.returncode, 2)
        self.assertIn('HALTED', result.stderr)

    def test_cli_doctor(self):
        result = subprocess.run([sys.executable, '-m', 'azworxquant', 'doctor'], cwd=ROOT,
                                env={**os.environ, 'AQ_MODE': 'paper'}, capture_output=True, text=True, check=True)
        self.assertEqual(json.loads(result.stdout)['execution'], 'not_implemented')


if __name__ == '__main__':
    unittest.main()
