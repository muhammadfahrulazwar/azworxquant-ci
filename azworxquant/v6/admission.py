"""Fail closed for external market data until a reviewed engine is selected.

Historical (authorized-historical) data is admitted only inside ``historical_admission``,
which requires ALL of: the RC10 publication-age deadline, a reviewed evidence file pinned by
hash in the repository, a verified native build, a clean dependency security review, an
installed-wheel integrity check against the on-disk RECORD, and RC10 fixture parity.
Passing the deadline alone never opens the gate.
"""
import base64
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from hashlib import sha256
from importlib import metadata
import json
import platform
from pathlib import Path
import sys
import sysconfig

REPO = Path(__file__).resolve().parents[2]
PIN_FILE = REPO / "docs" / "v6" / "NATIVE_ADMISSION_PIN.json"
PUBLICATION_AGE_UTC = datetime.fromisoformat("2026-12-10T10:08:15.108030+07:00").astimezone(timezone.utc)
RC10_VERSION = "2.0.0rc10"
STRATEGIES = ["S0", "S1", "S2"]
# V1 can only run S0 and S1, so V1/RC10 parity is possible for those two only. S2 stays research-only
# and must never be claimed as parity-verified. These are the exact scenarios of tools/v6_compare_rc10.py.
EXPECTED_PARITY = {"control": "S0", "round_trip": "S1", "kill_switch": "S1", "wide_spread": "S1",
                   "expired": "S1", "gap_stop": "S1", "duplicate_time": "S0"}
PARITY_STRATEGIES = ["S0", "S1"]
REQUIRED_PROVENANCE = ("source.txt", "source.patch", "Cargo.baseline.lock", "Cargo.lock", "rustc.txt", "maturin.txt",
                       "cargo-metadata.json", "wheel-sha256.txt", "installed-wheel.txt", "native-elf.txt",
                       "source-sbom.cdx.json", "source-osv.json", "candidate-parity.txt", "candidate-tests.txt")
MUTABLE_DIST_INFO = ("INSTALLER", "REQUESTED", "direct_url.json", "RECORD")
_admitted: ContextVar[bool] = ContextVar("aq_historical_admitted", default=False)


def _text(value) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _hex(value) -> bool:
    return isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)


def installed_integrity(distribution) -> str:
    """Re-hash every file listed in the installed RECORD; return the RECORD sha256."""
    record = distribution.read_text("RECORD")
    if not record:
        raise ValueError("installed distribution has no RECORD")
    for line in record.splitlines():
        parts = line.rsplit(",", 2)
        if len(parts) != 3 or not parts[1]:
            continue  # RECORD itself and unhashed entries
        path, digest, _size = parts
        algorithm, _, expected = digest.partition("=")
        if algorithm != "sha256":
            raise ValueError("unsupported RECORD hash algorithm")
        data = Path(distribution.locate_file(path)).read_bytes()
        actual = base64.urlsafe_b64encode(sha256(data).digest()).rstrip(b"=").decode()
        if actual != expected:
            raise ValueError(f"installed file differs from RECORD: {path}")
    return sha256(record.encode()).hexdigest()


def content_manifest(pairs) -> str:
    """Digest of sorted (path, sha256-hex) pairs for every non-mutable wheel file."""
    lines = sorted(f"{path} {digest}" for path, digest in pairs
                   if not (".dist-info/" in path and path.rsplit("/", 1)[-1] in MUTABLE_DIST_INFO))
    return sha256("\n".join(lines).encode()).hexdigest()


def installed_content_manifest(distribution) -> str:
    """Content digest of the installed package from its RECORD (file bytes verified by installed_integrity)."""
    pairs = []
    for line in (distribution.read_text("RECORD") or "").splitlines():
        parts = line.rsplit(",", 2)
        if len(parts) == 3 and parts[1].startswith("sha256="):
            raw = base64.urlsafe_b64decode(parts[1][7:] + "=" * (-len(parts[1][7:]) % 4))
            pairs.append((parts[0], raw.hex()))
    return content_manifest(pairs)


def _parity_ok(parity) -> bool:
    if not isinstance(parity, dict) or parity.get("result") != "PASS":
        return False
    per = parity.get("per_scenario")
    return (parity.get("scenarios") == EXPECTED_PARITY and parity.get("strategies_covered") == PARITY_STRATEGIES
            and parity.get("s2_parity") == "not-covered-research-only"
            and isinstance(per, dict) and set(per) == set(EXPECTED_PARITY)
            and all(isinstance(v, dict) and _hex(v.get("v1")) and v.get("v1") == v.get("rc10") for v in per.values())
            and _hex(parity.get("baseline_sha256")) and parity.get("baseline_sha256") == parity.get("rc10_sha256"))


def _provenance_ok(build) -> bool:
    prov = build.get("provenance") if isinstance(build, dict) else None
    return (isinstance(prov, dict) and set(prov.get("files", {})) >= set(REQUIRED_PROVENANCE)
            and all(_hex(v) for v in prov["files"].values())
            and str(prov.get("workflow_run_id", "")).isdigit()
            and len(str(prov.get("workflow_commit", ""))) == 40
            and prov.get("workflow") == "v6-native-review")


def host_target() -> dict:
    """Interpreter facts the installed wheel must match: CPython tag, ABI, OS family, CPU."""
    machine = platform.machine().lower().replace("amd64", "x86_64").replace("arm64", "aarch64")
    family = {"win32": "win", "darwin": "macosx"}.get(sys.platform, "linux" if sys.platform.startswith("linux") else sys.platform)
    gil = "t" if sysconfig.get_config_var("Py_GIL_DISABLED") else ""
    tag = f"cp{sys.version_info.major}{sys.version_info.minor}{gil}"
    return {"python_tag": tag, "abi_tag": tag, "family": family, "machine": machine}


def _tag_matches_host(tag: str, host: dict) -> bool:
    parts = tag.split("-")
    if len(parts) != 3 or parts[0] != host["python_tag"] or parts[1] != host["abi_tag"]:
        return False
    plat = parts[2].lower()
    if host["family"] == "win":
        wanted = {"x86_64": "win_amd64", "aarch64": "win_arm64"}.get(host["machine"], "win_" + host["machine"])
        return plat == wanted
    if host["family"] == "linux":
        return plat.startswith(("manylinux", "musllinux", "linux")) and plat.endswith(host["machine"])
    if host["family"] == "macosx":
        return plat.startswith("macosx_") and plat.endswith(host["machine"])
    return False


def verify_target(distribution, wheel: dict, host: dict) -> list:
    """Evidence wheel tag, installed WHEEL tag, host interpreter and installed binaries must all agree."""
    unmet = []
    tag = wheel.get("wheel_tag")
    installed = [line.split(":", 1)[1].strip() for line in (distribution.read_text("WHEEL") or "").splitlines()
                 if line.startswith("Tag:")]
    if not isinstance(tag, str) or installed != [tag]:
        unmet.append("installed WHEEL tag differs from evidence")
    if not isinstance(tag, str) or not _tag_matches_host(tag, host):
        unmet.append("wheel platform or Python ABI does not match this host")
    binaries = wheel.get("binaries")
    if not isinstance(binaries, list) or not binaries:
        return unmet + ["native binary evidence missing"]
    recorded = {line.rsplit(",", 2)[0] for line in (distribution.read_text("RECORD") or "").splitlines()}
    for item in binaries:
        path = item.get("path") if isinstance(item, dict) else None
        if not (isinstance(path, str) and path.lower().endswith((".so", ".pyd", ".dylib")) and path in recorded
                and _hex(item.get("sha256")) and item.get("wheel_member_sha256") == item.get("sha256")):
            unmet.append("native binary not listed in installed RECORD")
            continue
        try:
            actual = sha256(Path(distribution.locate_file(path)).read_bytes()).hexdigest()
        except OSError:
            unmet.append(f"native binary missing on disk: {path}")
            continue
        if actual != item["sha256"]:
            unmet.append(f"native binary hash differs from evidence: {path}")
    return unmet

def verify_native_admission(evidence_path, *, now=None, pin_file=None, distribution=None, host=None) -> list:
    """Return the unmet requirements. An empty list means admitted. Bad evidence never raises."""
    now = now or datetime.now(timezone.utc)
    unmet = []
    if now < PUBLICATION_AGE_UTC:
        unmet.append("publication-age gate closed")
    try:
        raw = Path(evidence_path).read_bytes()
        pin = json.loads(Path(pin_file or PIN_FILE).read_text(encoding="utf-8"))
        evidence = json.loads(raw)
    except (OSError, TypeError, ValueError):
        return unmet + ["reviewed evidence or repository pin missing or unreadable"]
    if not isinstance(pin, dict) or pin.get("evidence_sha256") != sha256(raw).hexdigest():
        return unmet + ["evidence is not the reviewed, hash-pinned evidence"]
    if not isinstance(evidence, dict):
        return unmet + ["evidence malformed"]
    build, security, wheel, parity = (evidence.get(k) for k in
                                      ("native_build", "dependency_security", "installed_wheel", "parity"))
    # The admitted artifact is the audited rebuild (v6-native-review), never the PyPI reference wheel
    # used by earlier fixture work. Evidence names both and they must differ.
    if not (isinstance(build, dict) and build.get("verified") is True and build.get("version") == RC10_VERSION
            and build.get("build_kind") == "audited-rebuild"
            and _hex(build.get("wheel_sha256")) and _hex(build.get("reference_wheel_sha256"))
            and build["wheel_sha256"] != build["reference_wheel_sha256"]
            and _hex(build.get("source_patch_sha256")) and _hex(build.get("cargo_lock_sha256"))
            and len(str(build.get("upstream_rev", ""))) == 40):
        unmet.append("native build not verified")
    if not _provenance_ok(build):
        unmet.append("build provenance incomplete")
    if not (isinstance(security, dict) and security.get("osv_findings") == 0
            and security.get("unresolved_licenses") == 0 and _text(security.get("reviewed_by"))
            and _text(security.get("reviewed_at")) and _hex(security.get("sbom_sha256"))):
        unmet.append("dependency security review incomplete")
    if not (isinstance(wheel, dict) and isinstance(build, dict) and _hex(wheel.get("record_sha256"))
            and _hex(wheel.get("content_manifest_sha256"))
            and wheel.get("wheel_sha256") == build.get("wheel_sha256")):
        unmet.append("installed-wheel evidence incomplete")
    else:
        try:
            dist = distribution or metadata.distribution("nautilus_trader")
            if dist.version != RC10_VERSION:
                unmet.append("installed engine version is not RC10")
            elif installed_integrity(dist) != wheel["record_sha256"]:
                unmet.append("installed-wheel RECORD differs from evidence")
            elif installed_content_manifest(dist) != wheel["content_manifest_sha256"]:
                unmet.append("installed package contents differ from the reviewed wheel")
            else:
                unmet.extend(verify_target(dist, wheel, host or host_target()))
        except (metadata.PackageNotFoundError, ValueError, OSError) as error:
            unmet.append(f"installed-wheel integrity failed: {error}")
    if not _parity_ok(parity):
        unmet.append("RC10 fixture parity not shown")
    return unmet


@contextmanager
def historical_admission(evidence_path, **kwargs):
    unmet = verify_native_admission(evidence_path, **kwargs)
    if unmet:
        raise ValueError("historical admission refused: " + "; ".join(unmet))
    token = _admitted.set(True)
    try:
        yield
    finally:
        _admitted.reset(token)


def require_research_source(kind: str) -> None:
    if kind == "authorized-historical":
        if not _admitted.get():
            raise ValueError("external-input security gate is unresolved for Nautilus RC10")
        return
    if kind not in {"synthetic-fixture", "synthetic-vendor"}:
        raise ValueError("explicit supported dataset classification required")


def main(argv=None) -> int:
    import argparse
    parser = argparse.ArgumentParser(description='Report unmet RC10 historical admission requirements')
    parser.add_argument('evidence', type=Path)
    unmet = verify_native_admission(parser.parse_args(argv).evidence)
    print(json.dumps({'admitted': not unmet, 'unmet': unmet}))
    return 0 if not unmet else 3


if __name__ == '__main__':
    raise SystemExit(main())
