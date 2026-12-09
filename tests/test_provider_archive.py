"""Synthetic ZIP fixtures exercise the new provider, never fetch market data."""
from datetime import datetime, timedelta, timezone
from io import BytesIO
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from zipfile import ZipFile

from azworxquant.market_data.core import RawStore, reconcile, QualityError, DataError, GateBlocked, PayloadError, checksum
from azworxquant.market_data.providers import BinanceVisionProvider, month_bounds, filename, require_research
from azworxquant.market_data.dataset import DatasetStore

MONTH="2025-02"
START,END=month_bounds(MONTH)
NOW=END+timedelta(hours=1)


def fixture(month=MONTH, *, gap=False, bad_close=False):
    start,end=month_bounds(month)
    scale=1_000_000 if start.year>=2025 else 1000
    lines=[]
    t=start
    while t<end:
        op=int(t.timestamp())*scale
        if not (gap and t==start):
            lines.append(",".join(map(str,[op,"100","110","90","105","0.000000000000000001",op+3600*scale-(0 if bad_close else 1),"100",1,"0","0","0"])))
        t+=timedelta(hours=1)
    b=BytesIO()
    with ZipFile(b,"w") as z:
        z.writestr(filename(month)[:-4]+".csv","\n".join(lines))
    return b.getvalue()


class ArchiveTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.raw=RawStore(Path(self.tmp.name))

    def provider(self,blob,month=MONTH,bad_hash=False):
        return BinanceVisionProvider(self.raw,fixture_transport=lambda url,limit:
            ((("0"*64 if bad_hash else checksum(blob))+"  "+filename(month)+"\n").encode() if url.endswith("CHECKSUM") else blob),clock=lambda:NOW)

    def test_complete_month_and_exact_decimal(self):
        key=self.provider(fixture()).collect_month(MONTH)
        rows=reconcile(self.raw,[key],START,END)
        self.assertEqual(len(rows),672)
        self.assertEqual(rows[0].bar.to_wire()["volume"],"0.000000000000000001")
        self.assertEqual(rows[0].bar.symbol,"BTC_USDT")
        self.assertEqual(rows[0].bar.source,"synthetic")

    def test_2024_millisecond_semantics(self):
        month="2024-02"
        key=self.provider(fixture(month),month).collect_month(month)
        self.assertEqual(len(reconcile(self.raw,[key],*month_bounds(month))),696)

    def test_checksum_and_closed_rule(self):
        with self.assertRaises(PayloadError):
            self.provider(fixture(),bad_hash=True).collect_month(MONTH)
        key=self.provider(fixture(bad_close=True)).collect_month(MONTH)
        with self.assertRaises(QualityError):
            reconcile(self.raw,[key],START,END)

    def test_gap_rejected(self):
        key=self.provider(fixture(gap=True)).collect_month(MONTH)
        with self.assertRaises(QualityError):
            reconcile(self.raw,[key],START,END)

    def test_public_requires_explicit_purpose(self):
        with patch.dict("os.environ",{"AQ_ARCHIVE_PURPOSE":""}):
            with self.assertRaises(GateBlocked):
                BinanceVisionProvider(self.raw).collect_month(MONTH)

    def test_no_nonpaper(self):
        with patch.dict("os.environ",{"AQ_MODE":"live"}):
            with self.assertRaises(GateBlocked):
                self.provider(fixture()).collect_month(MONTH)
