"""Historical acquisition recovery and storage; synthetic data only."""
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from importlib.metadata import version, PackageNotFoundError
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from azworxquant.market_data.archive_resume import ArchiveJournal
from azworxquant.market_data.core import RawStore, reconcile, replay_hash, checksum, StorageError, QualityError
from azworxquant.market_data.providers import BinanceVisionProvider, filename
from azworxquant.market_data.dataset import DatasetStore
from test_provider_archive import fixture, MONTH, START, END, NOW


def provider(raw, transport=None, clock=None):
    blob=fixture()
    def fetch(url,limit):
        return (checksum(blob)+"  "+filename(MONTH)+"\n").encode() if url.endswith("CHECKSUM") else blob
    return BinanceVisionProvider(raw,fixture_transport=transport or fetch,clock=clock or (lambda:NOW))


class ResumeTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name)
        self.raw=RawStore(self.root)

    def test_resume_no_download(self):
        key=ArchiveJournal(self.raw,provider(self.raw)).collect(MONTH)
        p=provider(self.raw,lambda *_:self.fail("Unexpected redownload"))
        self.assertEqual(ArchiveJournal(RawStore(self.root),p).collect(MONTH),key)

    def test_concurrent_acquisition_single_download(self):
        blob=fixture()
        calls=[]
        def fetch(url,limit):
            calls.append(url)
            return (checksum(blob)+"  "+filename(MONTH)+"\n").encode() if url.endswith("CHECKSUM") else blob
        a=ArchiveJournal(self.raw,provider(self.raw,fetch))
        b=ArchiveJournal(RawStore(self.root),provider(RawStore(self.root),fetch))
        with ThreadPoolExecutor(max_workers=2) as pool:
            keys=list(pool.map(lambda x:x.collect(MONTH),(a,b)))
        self.assertEqual(keys[0],keys[1])
        self.assertEqual(len(calls),2)

    def test_interrupted_download_and_resume(self):
        blob=fixture()
        def fail(url,limit):
            if url.endswith("CHECKSUM"):
                return (checksum(blob)+"  "+filename(MONTH)+"\n").encode()
            raise OSError("Interrupted fixture download")
        with self.assertRaises(OSError):
            ArchiveJournal(self.raw,provider(self.raw,fail)).collect(MONTH)
        self.assertEqual(len(list(self.root.glob("raw/*.json"))),0)
        key=ArchiveJournal(self.raw,provider(self.raw)).collect(MONTH)
        self.assertEqual(len(reconcile(self.raw,[key],START,END)),672)

    def test_abrupt_process_death_before_commit(self):
        code="""import os,sys
from pathlib import Path
from azworxquant.market_data.core import RawStore
from azworxquant.market_data.archive_resume import ArchiveJournal
from test_archive_resume import provider,MONTH
raw=RawStore(Path(sys.argv[1]))
p=provider(raw)
real=p.collect_month
def die(month):
    real(month)
    os._exit(17)
p.collect_month=die
ArchiveJournal(raw,p).collect(MONTH)
"""
        env=dict(os.environ)
        env["PYTHONPATH"]=str(Path(__file__).resolve().parent)+os.pathsep+str(Path(__file__).resolve().parents[1])
        child=subprocess.run([sys.executable,"-c",code,str(self.root)],env=env,timeout=30)
        self.assertEqual(child.returncode,17)
        self.assertEqual(len(list(self.root.glob("raw/*.json"))),1)
        key=ArchiveJournal(self.raw,provider(self.raw)).collect(MONTH)
        self.assertEqual(len(reconcile(self.raw,[key],START,END)),672)

    def test_corrupt_checkpoint_fails_closed(self):
        key=ArchiveJournal(self.raw,provider(self.raw)).collect(MONTH)
        (self.root/"raw"/(key+".json")).write_bytes(b"broken")
        with self.assertRaises(StorageError):
            ArchiveJournal(self.raw,provider(self.raw)).collect(MONTH)

    def test_repeated_capture_economic_identity(self):
        a=provider(self.raw).collect_month(MONTH)
        b=provider(self.raw,clock=lambda:NOW+timedelta(hours=1)).collect_month(MONTH)
        self.assertNotEqual(a,b)
        x=reconcile(self.raw,[a],START,END)
        y=reconcile(self.raw,[b],START,END)
        self.assertEqual([z.bar.event_id for z in x],[z.bar.event_id for z in y])
        self.assertNotEqual(replay_hash(x),replay_hash(y))
        self.assertEqual(replay_hash(reconcile(self.raw,[a,b],START,END)),replay_hash(x))

    def test_archive_parquet_restart_and_interrupted_manifest(self):
        try:
            self.assertEqual(version("duckdb"),"1.4.4")
        except PackageNotFoundError:
            if os.environ.get("AQ_REQUIRE_CANDIDATES")=="1":
                self.fail("Required DuckDB missing")
            self.skipTest("DuckDB candidate not installed")
        key=ArchiveJournal(self.raw,provider(self.raw)).collect(MONTH)
        ds=DatasetStore(self.raw)
        from azworxquant.market_data.dataset import publish
        def interrupted(path,data):
            if path.parent.name=="manifests":
                raise StorageError("Injected interruption")
            return publish(path,data)
        with patch("azworxquant.market_data.dataset.publish",side_effect=interrupted):
            with self.assertRaises(StorageError):
                ds.build([key],START,END,code_sha="a"*64,config_sha="b"*64)
        self.assertFalse(list(self.root.glob("manifests/*.json")))
        reopened=DatasetStore(RawStore(self.root))
        manifest=reopened.build([key],START,END,code_sha="a"*64,config_sha="b"*64)
        m,rows=reopened.verify(manifest)
        self.assertEqual(m["count"],672)
        self.assertEqual(m["symbol"],"BTC_USDT")
        self.assertTrue(m["synthetic"])
        self.assertEqual(len(rows),672)
        self.assertEqual(rows[0]["volume"],"0.000000000000000001")
        self.assertEqual(m["replay_hash"],replay_hash(reconcile(self.raw,[key],START,END)))
        self.assertEqual(len(reopened.query(manifest,START,START+timedelta(hours=1))),1)
        self.assertEqual(manifest,reopened.build([key],START,END,code_sha="a"*64,config_sha="b"*64))
