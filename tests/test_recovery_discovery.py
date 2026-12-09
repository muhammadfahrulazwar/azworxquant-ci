"""Regression/fault injection using explicitly synthetic data."""
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from azworxquant.market_data.core import RawStore, DataError, GateBlocked, QualityError, StorageError
from azworxquant.market_data.checkpoint import save
from azworxquant.market_data.stream import StreamTracker
from azworxquant.market_data.discovery import FixtureDiscovery, probe_public
from azworxquant.market_data.indodax import Response
from test_market_data import NOW, H, candle, receipt, payload

ACK=b'{"id":2,"result":{"recoverable":true,"epoch":"fixture","offset":0}}'


class DurableTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store=RawStore(Path(self.temp.name))
        self.now=NOW
        self.mono=0

    def tracker(self):
        return StreamTracker(self.store,clock=lambda:self.now,monotonic=lambda:self.mono)

    def checkpoint(self, start=None, end=None, close="105"):
        start=start or NOW-H
        end=end or NOW
        rows=[]
        t=start
        while t<end:
            rows.append(candle(t,Close=close))
            t+=H
        key=self.store.put(receipt(rows,start=start,end=end,now=self.now))
        return save(self.store,[key],start,end)

    def test_restart_requires_recovery_and_overlap(self):
        first=self.tracker()
        first.recover(self.checkpoint(),self.now)
        first.begin(ACK)
        restarted=self.tracker()
        with self.assertRaises(QualityError):
            restarted.begin(ACK)
        self.now=NOW+H
        with self.assertRaises(QualityError):
            restarted.recover(self.checkpoint(NOW,NOW+H),self.now)
        with self.assertRaises(QualityError):
            restarted.recover(self.checkpoint(NOW-H,NOW+H,close="106"),self.now)
        restarted.recover(self.checkpoint(NOW-H,NOW+H),self.now)
        restarted.begin(ACK)
        self.assertFalse(restarted.needs_recovery)

    def test_delayed_ack_and_single_use(self):
        tracker=self.tracker()
        cp=self.checkpoint()
        tracker.recover(cp,self.now)
        self.mono=31
        with self.assertRaises(QualityError):
            tracker.begin(ACK)
        tracker.recover(cp,self.now)
        tracker.begin(ACK)
        with self.assertRaises(QualityError):
            tracker.begin(ACK)
        self.assertTrue(tracker.needs_recovery)

    def test_wall_clock_regression(self):
        tracker=self.tracker()
        tracker.recover(self.checkpoint(),self.now)
        self.now-=timedelta(seconds=1)
        with self.assertRaises(QualityError):
            tracker.begin(ACK)

    def test_checkpoint_corrupt_after_permit(self):
        tracker=self.tracker()
        cp=self.checkpoint()
        tracker.recover(cp,self.now)
        (self.store.root/"checkpoints"/(cp+".json")).write_bytes(b"corrupt")
        with self.assertRaises(StorageError):
            tracker.begin(ACK)
        self.assertTrue(tracker.needs_recovery)

    def test_two_concurrent_issuers_one_generation(self):
        cp=self.checkpoint()
        a,b=self.tracker(),self.tracker()
        with ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(lambda t:t.recover(cp,self.now),[a,b]))
        admitted=0
        for tracker in (a,b):
            try:
                tracker.begin(ACK)
                admitted+=1
            except QualityError:
                pass
        self.assertEqual(admitted,1)

    def test_interrupted_transaction_rolls_back(self):
        tracker=self.tracker()
        cp=self.checkpoint()
        tracker.recover(cp,self.now)
        with self.assertRaises(RuntimeError):
            with tracker.journal.transaction() as db:
                db.execute("UPDATE recovery SET checkpoint='bad'")
                raise RuntimeError("injected crash before commit")
        tracker.begin(ACK)
        self.assertFalse(tracker.needs_recovery)

    def test_journal_corruption_halts(self):
        tracker=self.tracker()
        tracker.recover(self.checkpoint(),self.now)
        tracker.disconnect()
        tracker.journal.path.write_bytes(b"not sqlite")
        with self.assertRaises(StorageError):
            self.tracker()


class DiscoveryTests(unittest.TestCase):
    def test_one_request_no_raw_admission(self):
        calls=[]
        def transport(params):
            calls.append(params)
            return Response(200,payload([candle(NOW-H)]))
        probe=FixtureDiscovery(transport,lambda:NOW)
        result=probe.probe(NOW-H)
        self.assertEqual(result.source,"synthetic")
        self.assertEqual(result.row_count,1)
        self.assertIn("Time",result.field_names)
        self.assertFalse(hasattr(result,"payload"))
        with self.assertRaises(GateBlocked):
            probe.probe(NOW-H)
        self.assertEqual(len(calls),1)

    def test_429_no_retry(self):
        calls=[]
        def transport(params):
            calls.append(params)
            return Response(429,b"rate limit")
        probe=FixtureDiscovery(transport,lambda:NOW)
        self.assertEqual(probe.probe(NOW-H).status,429)
        with self.assertRaises(GateBlocked):
            probe.probe(NOW-H)
        self.assertEqual(len(calls),1)

    def test_future_and_public_gate(self):
        probe=FixtureDiscovery(lambda _:self.fail("unexpected transport"),lambda:NOW)
        with self.assertRaises(DataError):
            probe.probe(NOW)
        with self.assertRaises(GateBlocked):
            probe_public()
