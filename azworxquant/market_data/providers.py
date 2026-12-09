"""Historical archive provider boundary; no order or streaming capabilities."""
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from io import BytesIO
import csv
import os
import re
import time
from typing import Protocol
from urllib.request import Request, build_opener, HTTPRedirectHandler, ProxyHandler
from urllib.error import URLError
from zipfile import ZipFile, BadZipFile

from ..contracts import MarketBar, utc_text
from .core import ARCHIVE, HOUR, MAX_BYTES, DataError, GateBlocked, PayloadError, QualityError, TransportError, Observed, Receipt, checksum, fixed, utc

TERMS_BLOB = "d47bf55acfd83456d6fe57b31f400b42bda83c19"
BASE = "https://data.binance.vision/data/spot/monthly/klines/BTCUSDT/1h/"
PURPOSE = "private-noncommercial-historical-research"


def require_research():
    if os.environ.get("AQ_MODE","paper") != "paper" or os.environ.get("AQ_ARCHIVE_PURPOSE") != PURPOSE:
        raise GateBlocked("Explicit noncommercial research purpose required")


def require_access():
    require_research()
    # Owner records a genuine eligibility review and accepts applicable terms
    # personally. This is an operator guardrail, not legal verification.
    if os.environ.get("AQ_ARCHIVE_ACCESS_REVIEW") != TERMS_BLOB:
        raise GateBlocked("Owner eligibility/terms review required before real acquisition")
    if os.environ.get("AQ_ARCHIVE_SECURITY_REVIEW") != "approved":
        raise GateBlocked("Independent dependency security review required")


def month_bounds(month):
    if not isinstance(month,str) or not re.fullmatch(r"20\d\d-(0[1-9]|1[0-2])",month):
        raise DataError("Expected YYYY-MM")
    y,m=map(int,month.split("-"))
    start=datetime(y,m,1,tzinfo=timezone.utc)
    end=datetime(y+(m==12),1 if m==12 else m+1,1,tzinfo=timezone.utc)
    return start,end


def filename(month):
    month_bounds(month)
    return "BTCUSDT-1h-"+month+".zip"


def validate_archive_request(params, payload):
    if set(params)!={"month","checksum","url","terms_blob"} or params["terms_blob"]!=TERMS_BLOB:
        raise PayloadError("Invalid archive provenance")
    name=filename(params["month"])
    if params["url"]!=BASE+name or not isinstance(params["checksum"],str):
        raise PayloadError("Invalid archive URL")
    # Keep the official checksum response text verbatim in request metadata.
    match=re.fullmatch(r"([0-9a-fA-F]{64})[ \t]+\*?"+re.escape(name)+r"\r?\n?",params["checksum"])
    if not match or match[1].lower()!=checksum(payload):
        raise PayloadError("Archive checksum mismatch")


def normalize_archive(raw, key):
    validate_archive_request(raw.request,raw.payload)
    if raw.status!=200:
        raise PayloadError("Unsuccessful archive")
    start,end=month_bounds(raw.request["month"])
    if utc(raw.received_at)<end:
        raise QualityError("Incomplete archive month")
    # The official spot archive switches to microseconds on 2025-01-01.
    scale=1_000_000 if start.year>=2025 else 1000
    name=filename(raw.request["month"])[:-4]+".csv"
    try:
        with ZipFile(BytesIO(raw.payload)) as z:
            infos=z.infolist()
            if len(infos)!=1 or infos[0].filename!=name or infos[0].file_size>MAX_BYTES:
                raise PayloadError("Unexpected archive member or size")
            text=z.read(infos[0]).decode("ascii")
    except (BadZipFile, OSError, UnicodeError, RuntimeError) as exc:
        raise PayloadError("Malformed archive") from exc
    result=[]
    prior=None
    for row in csv.reader(text.splitlines(),strict=True):
        if len(row)!=12 or not row[0].isdigit() or not row[6].isdigit():
            raise PayloadError("Unexpected kline schema")
        op,cl=int(row[0]),int(row[6])
        if op%(3600*scale) or cl!=op+3600*scale-1:
            raise QualityError("Invalid kline interval/unit")
        opened=datetime(1970,1,1,tzinfo=timezone.utc)+timedelta(seconds=op//scale)
        if not start<=opened<end or (prior is not None and opened<prior):
            raise QualityError("Out-of-range or regressing kline")
        prior=opened
        bar=MarketBar.from_wire({"schema_version":"1.0",
            "source":"synthetic" if raw.origin=="fixture" else "binance_vision",
            "symbol":"BTC_USDT","timeframe":"1h","open_time":utc_text(opened),
            "close_time":utc_text(opened+HOUR),"received_at":utc_text(raw.received_at),
            **dict(zip(("open","high","low","close","volume"),map(fixed,row[1:6])))})
        result.append(Observed(bar,key))
        if len(result)>745:
            raise QualityError("Archive row budget exceeded")
    return tuple(result)


class MarketDataProvider(Protocol):
    def collect_month(self, month: str) -> str: ...


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):
        return None


def download(url, limit):
    """Fixed host/path, no credentials, no redirects, no retry after denial."""
    require_access()
    if not url.startswith(BASE) or not re.fullmatch(r"BTCUSDT-1h-20\d\d-(0[1-9]|1[0-2])\.zip(?:\.CHECKSUM)?",url[len(BASE):]):
        raise DataError("Unexpected archive path")
    try:
        with build_opener(ProxyHandler({}), NoRedirect()).open(Request(url,headers={"User-Agent":"AzworxQuant-research/0.1"}),timeout=20) as response:
            if response.status!=200:
                raise TransportError("Archive HTTP failure")
            data=response.read(limit+1)
            if len(data)>limit:
                raise PayloadError("Archive exceeds byte limit")
            return data
    except (URLError,OSError,TimeoutError) as exc:
        raise TransportError("Archive request failed: "+str(exc)) from exc


class BinanceVisionProvider:
    def __init__(self,store,*,fixture_transport=None,clock=None):
        self.store=store
        self.fixture=fixture_transport is not None
        self.transport=fixture_transport or download
        self.clock=clock or (lambda:datetime.now(timezone.utc))
        self.last=None

    def collect_month(self,month):
        if os.environ.get("AQ_MODE","paper")!="paper":
            raise GateBlocked("Non-paper collection forbidden")
        if not self.fixture:
            require_access()
        start,end=month_bounds(month)
        if utc(self.clock())<end:
            raise QualityError("Only completed months")
        url=BASE+filename(month)
        check=self.transport(url+".CHECKSUM",512).decode("ascii")
        if not self.fixture:
            time.sleep(1)
        data=self.transport(url,MAX_BYTES)
        now=utc(self.clock())
        if self.last is not None and now<self.last:
            raise QualityError("Receipt clock regression")
        self.last=now
        return self.store.put(Receipt("fixture" if self.fixture else "public",ARCHIVE,
            {"month":month,"checksum":check,"url":url,"terms_blob":TERMS_BLOB},now,200,data))
