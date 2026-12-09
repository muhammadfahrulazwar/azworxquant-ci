"""Mission 14 historical S0/S1/S2 + Chronos-Bolt pilot: gate status, unsigned receipt, one fail-closed run command.

Run from the repo root as python -m tools.mission14_pilot <subcommand>.
Subcommands:
  status   print both admission gates (human approval receipt, native RC10 publication-age gate)
  prepare  verify the private dataset and write UNSIGNED review/approval templates outside the repo
  run      fail closed unless all three gates pass (approval, age, pinned native evidence), then import, run S0/S1/S2 dev + holdout and Chronos-Bolt

This tool never signs, fabricates or edits an approval, never downloads data and never
loosens azworxquant.v6.admission. Historical bytes stay outside the repository.
"""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
from azworxquant.contracts import canonical_json, parse_utc
from azworxquant.market_data.core import checksum, publish
from azworxquant.v6.tick_import import REPO

NATIVE_GATE_UTC = datetime.fromisoformat("2026-12-10T10:08:15.108030+07:00").astimezone(timezone.utc)
SOURCE_ZIP_SHA256 = "34cfc9f2412e88ba345692077e952b4c34f17a011af0eb7b2fbac34165ec075f"
SOURCE_CSV_SHA256 = "cfe21e5e20070d99d611d55db87a581a0747ee1b1273601676484f86c1d7f758"
NORMALIZED_SHA256 = "b0c40818a9267369172fca452197aca1fe0f0fc1b69dd5d59ea7c18bdfee4d72"
ORDINALS_SHA256 = "063f855409fce8d4329aa6fba862f9cf58bf5a051a3fe0d59779e9e1a8df8429"
MANIFEST_SHA256 = "e3dc4f0eb1cda9cef9ebcbb57d7cb51b7271c5af1acbb52b11f0aa6816e3c48d"
ROWS = 32375
BIND_KEYS = ("sha256", "rights_ref", "rights_scope", "provider", "feed")
OWNER_KEYS = ("approved_by", "reviewed_at", "permission_evidence")
PRIVATE = Path(os.environ.get("LOCALAPPDATA", str(Path.home()))) / "AzworxQuant" / "private_histdata"
RIGHTS_REF = "https://www.histdata.com/f-a-q/"
PROVIDER = "HistData"
FEED = "Generic ASCII Tick Data Quotes XAUUSD November 2026"
SESSION = ("2026-11-02T14:00:00Z", "2026-11-02T15:00:00Z")
# Settlement and instrument sizing from the 07B draft. The 6-decimal research tick cannot settle in exact USD
# cents, so native-exact (RC10 only) is required. Risk limits are deliberately absent: they keep their defaults.
SIMULATION_CONFIG = {"settlement": "native-exact", "quantity": "1", "quantity_step": "1", "fee": "0.25"}


def native_gate(now=None) -> dict:
    now = now or datetime.now(timezone.utc)
    open_ = now >= NATIVE_GATE_UTC
    return {"gate": "native-rc10-publication-age", "status": "PASS" if open_ else "CLOSED",
            "detail": f"opens {NATIVE_GATE_UTC.isoformat()} (2026-12-10T10:08:15.108030+07:00)"}


def approval_gate(path) -> dict:
    """PASS only when a human filled the owner fields and the receipt binds the dataset hashes."""
    gate = {"gate": "human-owner-approval", "status": "CLOSED"}
    if path is None or not Path(path).is_file():
        return {**gate, "detail": "no signed approval receipt supplied"}
    try:
        receipt = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {**gate, "detail": "approval receipt unreadable"}
    expected = {"sha256": NORMALIZED_SHA256, "rights_ref": RIGHTS_REF, "provider": PROVIDER,
                "feed": FEED, "rights_scope": "local-research-and-retention"}
    if not isinstance(receipt, dict) or any(receipt.get(k) != v for k, v in expected.items()):
        return {**gate, "detail": "receipt does not bind the pinned dataset and rights scope"}
    missing = [k for k in OWNER_KEYS if not isinstance(receipt.get(k), str) or not receipt[k].strip()]
    if missing:
        return {**gate, "detail": "unsigned: missing " + ", ".join(missing)}
    try:
        reviewed = parse_utc(receipt["reviewed_at"])
    except ValueError:
        return {**gate, "detail": "reviewed_at is not a UTC timestamp"}
    if reviewed > datetime.now(timezone.utc):
        return {**gate, "detail": "reviewed_at lies in the future"}
    return {"gate": "human-owner-approval", "status": "PASS", "detail": "owner fields present and bound"}


def admission_gate(evidence, rc10_python, now=None) -> dict:
    """Publication age alone is insufficient: needs pinned evidence verified inside the RC10 venv."""
    gate = {"gate": "native-rc10-admission-evidence", "status": "CLOSED"}
    if evidence is None or rc10_python is None:
        return {**gate, "detail": "needs --native-evidence and --rc10-python"}
    try:
        done = subprocess.run([str(rc10_python), "-m", "azworxquant.v6.admission", str(evidence)],
                              cwd=REPO, text=True, capture_output=True, timeout=120)
        report = json.loads(done.stdout)
    except (OSError, ValueError, subprocess.TimeoutExpired):
        return {**gate, "detail": "evidence verification could not run"}
    if report.get("admitted") is True and done.returncode == 0:
        return {"gate": gate["gate"], "status": "PASS", "detail": "build, security, wheel integrity, parity verified"}
    return {**gate, "detail": "; ".join(report.get("unmet", ["unverified"]))}


def gates(approval, now=None, evidence=None, rc10_python=None):
    return [approval_gate(approval), native_gate(now), admission_gate(evidence, rc10_python, now)]


def verify_private(normalized_dir: Path) -> dict:
    """Re-hash the private artifacts. quality.json must be the status-member normalization."""
    names = {"normalized.csv": NORMALIZED_SHA256, "source-ordinals.txt": ORDINALS_SHA256,
             "quality.json": MANIFEST_SHA256}
    result = {}
    for name, expected in names.items():
        actual = checksum((normalized_dir / name).read_bytes())
        if actual != expected:
            raise ValueError(f"{name} checksum mismatch: {actual} != {expected}")
        result[name] = actual
    quality = json.loads((normalized_dir / "quality.json").read_text(encoding="utf-8"))
    if quality["source_zip_sha256"] != SOURCE_ZIP_SHA256 or quality["source_csv_sha256"] != SOURCE_CSV_SHA256:
        raise ValueError("quality.json is not bound to the pinned archive")
    if quality["normalized"]["rows"] != ROWS or quality["counts"].get("invalid_rows", 0) \
            or quality["counts"].get("crossed_rows", 0):
        raise ValueError("unexpected row counts")
    return result


def prepare(normalized_dir: Path) -> dict:
    if normalized_dir.resolve().is_relative_to(REPO):
        raise ValueError("private artifacts must stay outside the repository")
    verified = verify_private(normalized_dir)
    unsigned = {"schema": "mission-14-unsigned-owner-approval-v1", "sha256": NORMALIZED_SHA256,
                "rights_ref": RIGHTS_REF, "rights_scope": "local-research-and-retention",
                "provider": PROVIDER, "feed": FEED, "approved_by": None, "reviewed_at": None,
                "permission_evidence": None,
                "instruction": "Owner only: fill approved_by, reviewed_at (UTC ISO) and permission_evidence, "
                               "then pass the file to `run --approval`. Do not edit hashes."}
    manifest = {"provider": PROVIDER, "feed": FEED, "symbol": "XAU/USD", "format": "histdata-est",
                "data_kind": "authorized-historical", "price_precision": 6, "rights_ref": RIGHTS_REF,
                "rights_scope": "local-research-and-retention", "sha256": NORMALIZED_SHA256,
                "session_start_utc": SESSION[0], "session_end_utc": SESSION[1],
                "instrument_spec_ref": None, "approved_by": None, "approval_sha256": None}
    receipt = {"schema": "mission-14-owner-review-receipt-v2", "status": "pending-human-review",
               "verified_sha256": verified, "source_zip_sha256": SOURCE_ZIP_SHA256,
               "source_csv_sha256": SOURCE_CSV_SHA256, "rows": ROWS, "session_utc": list(SESSION),
               "quality_json_sha256_matches_draft": True,
               "quality_json_resolution": "The earlier quality.json (4f689242...) was produced WITHOUT "
                   "--status-member, so the 8 vendor-reported 3595s maintenance gaps were 'unclassified'. "
                   "The draft manifest (e3dc4f0e...) was produced WITH --status-member "
                   "DAT_ASCII_XAUUSD_T_202611.txt; re-running reproduces e3dc4f0e... byte for byte. "
                   "normalized.csv and source-ordinals.txt are identical in both runs.",
               "approved_by": None, "reviewed_at": None, "permission_evidence": None,
               "engine_admission": "blocked", "native_rc10_gate": NATIVE_GATE_UTC.isoformat()}
    out = normalized_dir / "pilot"
    for name, body in (("APPROVAL_UNSIGNED.json", unsigned), ("MANIFEST_TEMPLATE.json", manifest),
                       ("OWNER_REVIEW_RECEIPT_V2.json", receipt)):
        publish(out / name, (json.dumps(body, indent=2, sort_keys=True) + "\n").encode())
    return {"written_to": str(out), "verified": verified}


def _run(command, **kwargs):
    print("+", " ".join(map(str, command)), flush=True)
    return subprocess.run(command, check=True, text=True, capture_output=True, **kwargs).stdout


def run(args) -> int:
    state = gates(args.approval, evidence=args.native_evidence, rc10_python=args.rc10_python)
    print(json.dumps(state, indent=2))
    if any(g["status"] != "PASS" for g in state):
        print("BLOCKED: all three admission gates must pass; nothing was imported or executed.", file=sys.stderr)
        return 2
    for path in (args.workdir, args.approval, args.normalized_dir):
        if Path(path).resolve().is_relative_to(REPO):
            raise ValueError("keep historical bytes, approval and results outside the repository")
    receipt = Path(args.approval).read_bytes()
    approval = json.loads(receipt)
    manifest = json.loads((args.normalized_dir / "pilot" / "MANIFEST_TEMPLATE.json").read_text(encoding="utf-8"))
    manifest.update(approved_by=approval["approved_by"], approval_sha256=checksum(receipt),
                    instrument_spec_ref=args.instrument_spec_ref)
    if not args.instrument_spec_ref:
        raise ValueError("--instrument-spec-ref is required")
    work = Path(args.workdir)
    work.mkdir(parents=True, exist_ok=True)
    manifest_path = work / "manifest.json"
    manifest_path.write_bytes(canonical_json(manifest))
    py = sys.executable
    env = {**os.environ, "AQ_MODE": "paper"}
    store = work / "datasets"
    dataset = _run([py, "-m", "azworxquant.v6.tick_import", str(args.normalized_dir / "normalized.csv"),
                    str(manifest_path), str(store), "--approval", str(args.approval)], cwd=REPO).strip()
    database = work / "runs.db"
    config_path = work / "assumptions.json"
    config_path.write_text(json.dumps(SIMULATION_CONFIG, sort_keys=True) + "\n", encoding="utf-8")
    base = [str(args.rc10_python), "-m", "azworxquant.v6.historical", dataset, str(database),
            "--split", args.split, "--config", str(config_path),
            "--native-evidence", str(args.native_evidence)]
    dev = json.loads(_run(base, cwd=REPO, env=env))
    hold = json.loads(_run([*base, "--holdout"], cwd=REPO, env=env))
    journal = work / "predictions.db"
    predictions = []
    for row in dev:
        if row["scenario"] == "baseline":
            predictions.append(_run([str(args.ai_python), "-m", "azworxquant.v6.prediction", str(database),
                                     row["id"], str(journal), "--model", str(args.chronos_model)], cwd=REPO,
                                    env={**env, "PYTHONPATH": f"{args.chronos_src}{os.pathsep}{REPO}"}).strip())
    summary = {"dataset": dataset, "development_runs": [r["id"] for r in dev],
               "holdout_runs": [r["id"] for r in hold], "predictions": predictions}
    publish(work / f"pilot-summary-{checksum(canonical_json(summary))[:12]}.json",
            (json.dumps(summary, indent=2) + "\n").encode())
    print(json.dumps(summary, indent=2))
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    default_dir = PRIVATE / "202611_normalized_with_status"
    status = sub.add_parser("status")
    status.add_argument("--approval", type=Path)
    status.add_argument("--native-evidence", type=Path)
    status.add_argument("--rc10-python", type=Path)
    status.add_argument("--json-out", type=Path, help="write gate list for dashboard --admission-gates")
    prep = sub.add_parser("prepare")
    prep.add_argument("--normalized-dir", type=Path, default=default_dir)
    go = sub.add_parser("run")
    go.add_argument("--approval", type=Path, required=True)
    go.add_argument("--normalized-dir", type=Path, default=default_dir)
    go.add_argument("--workdir", type=Path, required=True)
    go.add_argument("--split", default="2026-11-02T14:30:00Z")
    go.add_argument("--instrument-spec-ref")
    go.add_argument("--rc10-python", type=Path, required=True)
    go.add_argument("--native-evidence", type=Path, required=True)
    go.add_argument("--ai-python", type=Path, required=True)
    go.add_argument("--chronos-src", type=Path, required=True)
    go.add_argument("--chronos-model", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.command == "status":
        state = gates(args.approval, evidence=args.native_evidence, rc10_python=args.rc10_python)
        print(json.dumps(state, indent=2))
        if args.json_out:
            args.json_out.write_text(json.dumps(state), encoding="utf-8")
        return 0
    if args.command == "prepare":
        print(json.dumps(prepare(args.normalized_dir), indent=2))
        return 0
    return run(args)


if __name__ == "__main__":
    raise SystemExit(main())
