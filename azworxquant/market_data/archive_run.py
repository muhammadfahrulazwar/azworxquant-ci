"""Explicit one-year research acquisition, local storage only; emits metadata not prices."""
import argparse
from pathlib import Path
import json
from datetime import datetime, timezone
from hashlib import sha256
import os
import time

from .core import RawStore, reconcile, replay_hash, DataError
from .providers import BinanceVisionProvider, require_access, month_bounds
from .archive_resume import ArchiveJournal
from .dataset import DatasetStore
from ..contracts import digest


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--year",type=int,required=True)
    p.add_argument("--root",type=Path,required=True)
    p.add_argument("--month",type=int,choices=range(1,13),help="Run one completed month before full year")
    args=p.parse_args()
    require_access()
    if not 2018<=args.year<datetime.now(timezone.utc).year:
        raise DataError("Choose one completed calendar year")
    repo=Path(__file__).resolve().parents[2]
    if args.root.resolve().is_relative_to(repo):
        raise DataError('Real data root must be outside repository checkout')
    raw=RawStore(args.root)
    provider=BinanceVisionProvider(raw)
    journal=ArchiveJournal(raw,provider)
    first,last=(args.month,args.month) if args.month else (1,12)
    start,_=month_bounds(f"{args.year}-{first:02}")
    _,end=month_bounds(f"{args.year}-{last:02}")
    keys=[]
    for month in range(first,last+1):
        key=journal.collect(f"{args.year}-{month:02}")
        keys.append(key)
        receipt=raw.read(key)
        print(json.dumps({"archive":receipt.request["url"],"raw_id":key,
            "checksum":receipt.request["checksum"].split()[0]}),flush=True)
        time.sleep(1)
    rows=reconcile(raw,keys,start,end)
    if any(row.bar.source!="binance_vision" for row in rows):
        raise DataError("Unexpected source")
    root=Path(__file__).resolve().parents[2]
    files=sorted((root/"azworxquant").rglob("*.py"))
    code=sha256(b"".join(p.relative_to(root).as_posix().encode()+b"\0"+p.read_bytes() for p in files)).hexdigest()
    config=sha256((root/"configs/paper.toml").read_bytes()).hexdigest()
    datasets=DatasetStore(raw)
    key=datasets.build(keys,start,end,code_sha=code,config_sha=config)
    manifest,loaded=DatasetStore(RawStore(args.root)).verify(key)
    if len(loaded)!=len(rows) or len(rows)!=int((end-start).total_seconds())//3600:
        raise DataError("Dataset coverage mismatch")
    if replay_hash(reconcile(RawStore(args.root),keys,start,end))!=manifest["replay_hash"]:
        raise DataError("Replay verification failed")
    print(json.dumps({"source":manifest["source"],"synthetic":manifest["synthetic"],
        "symbol":manifest["symbol"],"start":manifest["start"],"end":manifest["end"],
        "count":manifest["count"],"manifest_id":key,"replay_hash":manifest["replay_hash"],
        "economic_hash":digest([x.bar.event_id for x in rows]),"partitions":len(manifest["partitions"]),
        "raw_ids":keys,"code_sha256":code,"config_sha256":config},sort_keys=True),flush=True)


if __name__=="__main__":
    main()
