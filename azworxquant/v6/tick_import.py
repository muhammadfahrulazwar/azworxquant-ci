"""Validate a locally provided, authorized XAU/USD session for offline research."""
import argparse
import csv
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
import re

from azworxquant.contracts import canonical_json, parse_utc
from azworxquant.market_data.core import checksum, decode, publish
from azworxquant.v6.quotes import EST, QuoteTick

MAX_SESSION_BYTES = 64 * 1024 * 1024
REPO = Path(__file__).resolve().parents[2]


def normalize(raw: bytes, manifest: dict) -> tuple[QuoteTick, ...]:
    """Validate integrity and declared scope. Rights documents require human review."""
    for field in ("provider", "feed", "instrument_spec_ref", "rights_ref", "approved_by"):
        if not isinstance(manifest.get(field), str) or not manifest[field].strip():
            raise ValueError(f"missing {field}")
    if manifest.get("symbol") != "XAU/USD" or manifest.get("rights_scope") != "local-research-and-retention":
        raise ValueError("expected XAU/USD and documented local research and retention rights")
    if not raw or len(raw) > MAX_SESSION_BYTES or checksum(raw) != manifest.get("sha256"):
        raise ValueError("empty, oversized or mismatched source file")
    start, end = map(parse_utc, (manifest["session_start_utc"], manifest["session_end_utc"]))
    if not timedelta(0) < end - start <= timedelta(days=1):
        raise ValueError("expected a single declared UTC session of at most 24 hours")
    layout = manifest.get("format")
    if layout not in {"histdata-est", "utc-csv"}:
        raise ValueError("unsupported tick format")
    precision = manifest.get("price_precision")
    if type(precision) is not int or not 1 <= precision <= 6:
        raise ValueError("invalid instrument price precision")
    price_pattern = re.compile(rf"[0-9]{{1,12}}\.[0-9]{{{precision}}}")
    stamp_pattern = re.compile(r"[0-9]{8} [0-9]{9}")
    rows = csv.reader(raw.decode("ascii").splitlines(), strict=True)
    if layout == "utc-csv" and next(rows, None) != ["event_utc", "bid", "ask"]:
        raise ValueError("expected UTC CSV header event_utc,bid,ask")
    previous = None
    ticks = []
    kind = manifest.get("data_kind")
    if kind not in {"authorized-historical", "synthetic-vendor"}:
        raise ValueError("unsupported dataset classification")
    for row in rows:
        if len(row) != (4 if layout == "histdata-est" else 3):
            raise ValueError("invalid tick columns")
        stamp, bid, ask = row[:3]
        if not all(price_pattern.fullmatch(price) for price in (bid, ask)):
            raise ValueError("tick price does not match declared precision")
        if not Decimal(0) < Decimal(bid) <= Decimal(ask):
            raise ValueError("invalid bid/ask")
        if layout == "histdata-est":
            if not stamp_pattern.fullmatch(stamp) or row[3] != "0":
                raise ValueError("invalid HistData timestamp or tick volume")
            event = datetime.strptime(stamp, "%Y%m%d %H%M%S%f").replace(tzinfo=EST).astimezone(timezone.utc)
        else:
            event = parse_utc(stamp)
        if not start <= event < end or (previous is not None and event < previous):
            raise ValueError("tick outside session or out of order")
        ticks.append(QuoteTick(event, Decimal(bid), Decimal(ask), len(ticks) + 1,
                               manifest["sha256"], source=kind))
        previous = event
    if not ticks:
        raise ValueError("empty tick session")
    return tuple(ticks)


def summarize(ticks):
    return {"rows": len(ticks), "first_utc": ticks[0].event_utc.isoformat(),
            "last_utc": ticks[-1].event_utc.isoformat()}


def validate(raw: bytes, manifest: dict) -> dict:
    return summarize(normalize(raw, manifest))


def verify_approval(manifest, raw):
    if manifest.get("data_kind") != "authorized-historical":
        return
    if raw is None or checksum(raw) != manifest.get("approval_sha256"):
        raise ValueError("historical input requires a separate reviewed approval receipt")
    approval = decode(raw)
    if not isinstance(approval, dict) or any(
        approval.get(key) != manifest.get(key) for key in
        ("sha256", "rights_ref", "rights_scope", "approved_by", "provider", "feed")
    ):
        raise ValueError("approval receipt does not bind this dataset and rights scope")
    if any(not isinstance(approval.get(key), str) or not approval[key].strip()
           for key in ("reviewed_at", "permission_evidence")):
        raise ValueError("approval receipt requires review date and permission evidence")


def read_verified(directory: Path):
    directory = directory.resolve()
    paths = [directory / name for name in ("manifest.json", "ticks.csv")]
    if any(path.resolve().is_relative_to(REPO) for path in [directory, *paths]):
        raise ValueError("dataset must stay outside the repository")
    with paths[0].open("rb") as source:
        manifest = decode(source.read(64 * 1024 + 1))
    if not isinstance(manifest, dict) or manifest.get("sha256") != directory.name:
        raise ValueError("invalid content-addressed dataset")
    if manifest.get("data_kind") == "authorized-historical":
        receipt = directory / "approval.json"
        if not receipt.is_file() or receipt.resolve().is_relative_to(REPO):
            raise ValueError("historical input requires a separate reviewed approval receipt")
        with receipt.open("rb") as source:
            verify_approval(manifest, source.read(65537))
    with paths[1].open("rb") as source:
        ticks = normalize(source.read(MAX_SESSION_BYTES + 1), manifest)
    if manifest.get("validation") != summarize(ticks):
        raise ValueError("stored validation summary mismatch")
    return manifest, ticks


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("store", type=Path)
    parser.add_argument("--approval", type=Path)
    args = parser.parse_args()
    if any(path.resolve().is_relative_to(REPO) for path in (args.source, args.manifest, args.store)):
        parser.error("keep historical source, manifest and storage outside the repository")
    with args.source.open("rb") as source:
        raw = source.read(MAX_SESSION_BYTES + 1)
    with args.manifest.open("rb") as source:
        manifest = decode(source.read(64 * 1024 + 1))
    if not isinstance(manifest, dict):
        parser.error("expected a manifest object")
    approval = None
    if args.approval is not None:
        if args.approval.resolve().is_relative_to(REPO):
            parser.error("keep approval evidence outside the repository")
        with args.approval.open("rb") as source:
            approval = source.read(65537)
    verify_approval(manifest, approval)
    receipt = {**manifest, "validation": validate(raw, manifest)}
    path = args.store.resolve() / manifest["sha256"]
    if path.resolve().is_relative_to(REPO):
        parser.error("resolved storage path points into the repository")
    publish(path / "ticks.csv", raw)
    if manifest.get("data_kind") == "authorized-historical":
        publish(path / "approval.json", approval)
    publish(path / "manifest.json", canonical_json(receipt))
    print(path)


if __name__ == "__main__":
    main()
