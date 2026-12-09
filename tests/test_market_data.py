"""Synthetic fixtures only; no exchange network calls."""
import json
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from importlib.metadata import version, PackageNotFoundError
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from azworxquant.market_data.core import (
    CHANNEL, HISTORY, DataError, GateBlocked, PayloadError, QualityError,
    RawStore, Receipt, StorageError, TransportError, decode, fixed,
    missing_ranges, normalize, reconcile, replay_hash, publish,
)
from azworxquant.market_data.indodax import Collector, Response, public_get
from azworxquant.market_data.stream import StreamTracker, capture_public, session
from azworxquant.market_data.dataset import DatasetStore
from azworxquant.market_data.checkpoint import save, restore
from azworxquant.market_data.comparison import compare

START = datetime(2026, 1, 1, tzinfo=timezone.utc)
H = timedelta(hours=1)
NOW = START + 48 * H


def candle(t, **changes):
    return dict(Time=int(t.timestamp()), Open="100", High="110", Low="90",
                Close="105", Volume="0.000000000000000001", **{}) | changes


def payload(rows):
    return json.dumps(rows).encode()


def receipt(rows, start=START, end=START+2*H, now=NOW, origin="fixture"):
    return Receipt(origin, HISTORY, {"symbol":"BTCIDR","tf":"60",
                   "from":int(start.timestamp()),"to":int(end.timestamp())},
                   now, 200, payload(rows))


class MarketTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.store = RawStore(self.root)

    def pair(self):
        return self.store.put(receipt([candle(START), candle(START+H)]))

    def test_raw_integrity_and_idempotence(self):
        key = self.pair()
        self.assertEqual(key, self.pair())
        self.assertEqual(self.store.read(key).payload, receipt([candle(START), candle(START+H)]).payload)
        (self.root/"raw"/(key+".json")).write_bytes(b"bad")
        with self.assertRaises(StorageError):
            self.store.read(key)

    def test_storage_failure(self):
        (self.root/"raw").write_bytes(b"not a directory")
        with self.assertRaises(StorageError):
            self.pair()

    def test_atomic_collision(self):
        path = self.root/"one"
        publish(path,b"a")
        with self.assertRaises(StorageError):
            publish(path,b"b")
        self.assertEqual(path.read_bytes(),b"a")

    def test_public_gate(self):
        with self.assertRaises(GateBlocked):
            self.store.put(receipt([], origin="public"))
        with self.assertRaises(GateBlocked):
            Collector(self.store).collect(START,START+H)
        with self.assertRaises(GateBlocked):
            public_get({})
        with self.assertRaises(GateBlocked):
            capture_public(self.store,"not-a-public-token")

    def test_decimal(self):
        self.assertEqual(decode(b'{"x":0.000000000000000001}')["x"], Decimal("0.000000000000000001"))
        self.assertEqual(fixed(Decimal("1E-18")), "0.000000000000000001")
        for x in [1.0, True, Decimal("NaN"),Decimal("-1"), Decimal("0E+999999"),"1e3"]:
            with self.subTest(x=x), self.assertRaises(PayloadError):
                fixed(x)

    def test_bad_json(self):
        for raw in [b'{"x":1,"x":2}', b'NaN',b'\xff',b'{']:
            with self.subTest(raw=raw),self.assertRaises(PayloadError):
                decode(raw)

    def test_invalid_candle(self):
        for changes in [{"High":"1"},{"Volume":"-1"},{"Open":0},{"Time":int(START.timestamp())*1000},{"Time":int(START.timestamp())+1}]:
            key=self.store.put(receipt([candle(START,**changes)]))
            with self.subTest(changes=changes),self.assertRaises(DataError):
                normalize(self.store,key)

    def test_incomplete_boundary(self):
        key=self.store.put(receipt([candle(START),candle(START+H),candle(START+2*H)],now=START+H))
        self.assertEqual(len(normalize(self.store,key)),1)
        with self.assertRaises(QualityError):
            reconcile(self.store,[key],START,START+2*H)

    def test_gap_and_quarantine(self):
        key=self.store.put(receipt([candle(START+H)]))
        rows=reconcile(self.store,[key],START,START+2*H,complete=False)
        self.assertEqual(missing_ranges(START,START+2*H,rows),[(START,START+H)])
        with self.assertRaises(QualityError):
            reconcile(self.store,[key],START,START+2*H)
        self.assertTrue(list((self.root/"quarantine").glob("*.json")))

    def test_duplicate_and_conflict(self):
        key=self.pair()
        duplicate=self.store.put(receipt([candle(START)],now=NOW+H))
        rows=reconcile(self.store,[key,duplicate],START,START+2*H)
        self.assertEqual(len(rows),2)
        self.assertEqual(replay_hash(rows),replay_hash(reconcile(self.store,[key],START,START+2*H)))
        conflict=self.store.put(receipt([candle(START,Close="106")],now=NOW+H))
        with self.assertRaises(QualityError):
            reconcile(self.store,[key,conflict],START,START+2*H)

    def test_timestamp_regression(self):
        key=self.store.put(receipt([candle(START+H),candle(START)]))
        with self.assertRaises(QualityError):
            reconcile(self.store,[key],START,START+2*H)
        old=self.store.put(receipt([candle(START)],now=NOW-H))
        with self.assertRaises(QualityError):
            reconcile(self.store,[self.pair(),old],START,START+2*H)

    def collector(self,transport):
        return Collector(self.store,fixture=True,transport=transport,clock=lambda:NOW,
                         sleep=lambda _:None,monotonic=lambda:0)

    def test_retry_and_capture(self):
        replies=iter([Response(429,b"busy","2"),Response(503,b"unavailable"),Response(200,payload([candle(START)]))])
        keys=self.collector(lambda _:next(replies)).collect(START,START+H)
        self.assertEqual(len(keys),1)
        self.assertEqual(len(list((self.root/"raw").glob("*.json"))),3)

    def test_network_failure(self):
        def fail(_):
            raise OSError("fixture disconnect")
        with self.assertRaises(TransportError):
            self.collector(fail).collect(START,START+H)

    def test_retry_after_stop(self):
        with self.assertRaises(TransportError):
            self.collector(lambda _:Response(429,b"busy","120")).collect(START,START+H)

    def test_paper_only(self):
        with patch.dict(os.environ,{"AQ_MODE":"live"}),self.assertRaises(GateBlocked):
            self.collector(lambda _:Response(200,b"[]")).collect(START,START+H)

    def test_restart_and_backfill(self):
        key=self.store.put(receipt([candle(START+H)]))
        checkpoint=save(self.store,[key],START,START+2*H)
        start,end,keys=restore(RawStore(self.root),checkpoint)
        calls=[]
        def fetch(params):
            calls.append(params)
            return Response(200,payload([candle(START)]))
        keys,rows=self.collector(fetch).recover(start,end,keys)
        self.assertEqual(len(calls),1)
        self.assertEqual(calls[0]["to"],int((START+H).timestamp()))
        self.assertEqual(len(rows),2)
        self.assertEqual(replay_hash(rows),replay_hash(reconcile(RawStore(self.root),keys,start,end)))

    def test_checkpoint_corruption(self):
        key=save(self.store,[self.pair()],START,START+2*H)
        (self.root/"checkpoints"/(key+".json")).write_bytes(b"bad")
        with self.assertRaises(StorageError):
            restore(self.store,key)

    def test_comparison(self):
        rows=reconcile(self.store,[self.pair()],START,START+2*H)
        sample=[[int(x.bar.open_time.timestamp())*1000,"100","110","90","105","0.000000000000000001"] for x in rows]
        self.assertEqual(compare(rows,sample)["differences"],[])
        sample[0][4]="106"
        self.assertEqual(compare(rows,sample)["differences"],[(sample[0][0],"close")])
        self.assertEqual(len(compare(rows,sample[:1])["missing"]),1)

    def recover_stream(self, tracker):
        start = NOW - H
        key = self.store.put(receipt([candle(start)], start=start, end=NOW, now=NOW))
        checkpoint = save(self.store, [key], start, NOW)
        return tracker.recover(checkpoint, NOW)

    def test_stream_disconnect(self):
        tracker=StreamTracker(self.store, clock=lambda: NOW)
        ack=b'{"id":2,"result":{"recoverable":true,"epoch":"fixture","offset":0}}'
        self.recover_stream(tracker)
        tracker.begin(ack)
        def frame(offset):
            return payload({"result":{"channel":CHANNEL,"data":{"offset":offset,"data":[[int(START.timestamp()),1,"100","0.01"]]}}})
        self.assertEqual(len(tracker.ingest(frame(1),NOW)),1)
        self.assertEqual(tracker.ingest(frame(1),NOW),())
        with self.assertRaises(QualityError):
            tracker.ingest(frame(3),NOW)
        self.assertTrue(tracker.needs_recovery)
        with self.assertRaises(QualityError):
            tracker.begin(ack)
        self.recover_stream(tracker)
        tracker.begin(ack)
        self.assertEqual(len(tracker.ingest(frame(1),NOW)),1)
        tracker.disconnect()
        with self.assertRaises(QualityError):
            tracker.ingest(frame(2),NOW)

    def test_stream_bad_ack_disconnects(self):
        tracker=StreamTracker(self.store, clock=lambda: NOW)
        self.recover_stream(tracker)
        tracker.begin(b'{"id":2,"result":{"recoverable":true,"epoch":"fixture","offset":0}}')
        self.recover_stream(tracker)
        with self.assertRaises(PayloadError):
            tracker.begin(b'{')
        self.assertTrue(tracker.needs_recovery)

    def test_session_fixture(self):
        tracker=StreamTracker(self.store, clock=lambda: NOW)
        frames=iter(['{"id":1,"result":{}}','{"id":2,"result":{"recoverable":true,"epoch":"fixture","offset":0}}',
                     payload({"result":{"channel":CHANNEL,"data":{"offset":1,"data":[[int(START.timestamp()),1,"100","0.01"]]}}})])
        class Socket:
            sent=[]
            def send(self,value):
                self.sent.append(json.loads(value))
            def recv(self,timeout):
                return next(frames)
        socket=Socket()
        self.recover_stream(tracker)
        self.assertEqual(len(session(tracker,socket,auth_token="fixture",max_frames=1,clock=lambda:NOW)),1)
        self.assertEqual(socket.sent[1]["params"]["channel"],CHANNEL)
        self.assertTrue(tracker.needs_recovery)

    def test_stream_recovery_rejects_incomplete_checkpoint(self):
        tracker = StreamTracker(self.store, clock=lambda: NOW)
        start = NOW - 2*H
        key = self.store.put(receipt([candle(start)], start=start, end=NOW, now=NOW))
        checkpoint = save(self.store, [key], start, NOW)
        with self.assertRaises(QualityError):
            tracker.recover(checkpoint, NOW)
        self.assertTrue(tracker.needs_recovery)
        with self.assertRaises(QualityError):
            tracker.begin(b'{"id":2,"result":{"recoverable":true,"epoch":"fixture","offset":0}}')

    def test_stream_recovery_rejects_stale_checkpoint(self):
        tracker = StreamTracker(self.store, clock=lambda: NOW)
        checkpoint = self.recover_stream(tracker)
        with self.assertRaises(QualityError):
            tracker.recover(checkpoint, NOW+H)
        self.assertTrue(tracker.needs_recovery)

    def test_dataset_candidate(self):
        try:
            installed=version("duckdb")
        except PackageNotFoundError:
            if os.environ.get("AQ_REQUIRE_CANDIDATES")=="1":
                self.fail("Required DuckDB candidate missing")
            self.skipTest("DuckDB candidate not installed")
        self.assertEqual(installed,"1.4.4")
        store=DatasetStore(self.store)
        key=store.build([self.pair()],START,START+2*H,code_sha="a"*64,config_sha="b"*64)
        manifest,rows=DatasetStore(RawStore(self.root)).verify(key)
        self.assertEqual(manifest["count"],2)
        self.assertTrue(manifest["synthetic"])
        self.assertEqual(rows[0]["volume"],"0.000000000000000001")
        self.assertEqual(len(store.query(key,START,START+H)),1)
        parquet=next((self.root/"parquet").rglob("*.parquet"))
        parquet.write_bytes(b"corrupt")
        with self.assertRaises(StorageError):
            store.verify(key)

    def test_websocket_candidate_import(self):
        try:
            installed=version("websockets")
        except PackageNotFoundError:
            if os.environ.get("AQ_REQUIRE_CANDIDATES")=="1":
                self.fail("Required websockets candidate missing")
            self.skipTest("websockets candidate not installed")
        if installed!="16.0" and os.environ.get("AQ_REQUIRE_CANDIDATES")!="1":
            self.skipTest("Candidate version differs")
        self.assertEqual(installed,"16.0")
        from websockets.sync.client import connect
        self.assertTrue(callable(connect))
