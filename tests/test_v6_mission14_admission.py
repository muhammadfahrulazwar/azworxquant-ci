"""Historical admission needs more than the publication-age deadline. Synthetic evidence only."""
import base64
from datetime import timedelta
from hashlib import sha256
from importlib import metadata
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from azworxquant.v6 import admission
from azworxquant.v6.backtest import _run

AFTER = admission.PUBLICATION_AGE_UTC + timedelta(seconds=1)
H = "a" * 64


def _record_hash(data: bytes) -> str:
    return "sha256=" + base64.urlsafe_b64encode(sha256(data).digest()).rstrip(b"=").decode()


class AdmissionEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        site = self.root / "site"
        info = site / "nautilus_trader-2.0.0rc10.dist-info"
        info.mkdir(parents=True)
        (site / "module.py").write_bytes(b"synthetic module")
        host = admission.host_target()
        plat = {"win": "win_amd64", "linux": "manylinux_2_17_" + host["machine"], "macosx": "macosx_11_0_" + host["machine"]}[host["family"]]
        self.tag = f"{host['python_tag']}-{host['abi_tag']}-{plat}"
        (site / "native.bin.so").write_bytes(b"synthetic native binary")
        (info / "METADATA").write_text("Metadata-Version: 2.1\nName: nautilus_trader\nVersion: 2.0.0rc10\n")
        (info / "WHEEL").write_text(f"Wheel-Version: 1.0\nTag: {self.tag}\n")
        (info / "RECORD").write_text(f"module.py,{_record_hash(b'synthetic module')},16\n"
                                     f"native.bin.so,{_record_hash(b'synthetic native binary')},23\n"
                                     "nautilus_trader-2.0.0rc10.dist-info/RECORD,,\n")
        self.dist = metadata.PathDistribution(info)
        self.module = site / "module.py"
        self.binary = site / "native.bin.so"
        self.evidence = {
            "native_build": {"verified": True, "build_kind": "audited-rebuild", "version": "2.0.0rc10", "wheel_sha256": H,
                             "reference_wheel_sha256": "9" * 64, "upstream_rev": "b" * 40,
                             "source_patch_sha256": "7" * 64, "cargo_lock_sha256": "8" * 64,
                             "provenance": {"workflow": "v6-native-review", "workflow_run_id": "123456789",
                                            "workflow_commit": "c" * 40,
                                            "files": {name: "6" * 64 for name in admission.REQUIRED_PROVENANCE}}},
            "dependency_security": {"osv_findings": 0, "unresolved_licenses": 0, "sbom_sha256": "c" * 64,
                                    "reviewed_by": "synthetic-reviewer", "reviewed_at": "2026-12-10T00:00:00Z"},
            "installed_wheel": {"wheel_sha256": H, "record_sha256": admission.installed_integrity(self.dist),
                                "wheel_tag": self.tag, "content_manifest_sha256": admission.installed_content_manifest(self.dist),
                                "binaries": [{"path": "native.bin.so", "sha256": sha256(b"synthetic native binary").hexdigest(),
                                             "wheel_member_sha256": sha256(b"synthetic native binary").hexdigest()}]},
            "parity": {"result": "PASS", "scenarios": dict(admission.EXPECTED_PARITY),
                       "strategies_covered": ["S0", "S1"], "s2_parity": "not-covered-research-only",
                       "per_scenario": {n: {"v1": "d" * 64, "rc10": "d" * 64} for n in admission.EXPECTED_PARITY},
                       "baseline_sha256": "d" * 64, "rc10_sha256": "d" * 64},
        }
        self.pin = self.root / "pin.json"

    def check(self, evidence=None, *, now=AFTER, pin=True, host=None):
        path = self.root / "evidence.json"
        path.write_text(json.dumps(evidence or self.evidence, sort_keys=True))
        if pin:
            self.pin.write_text(json.dumps({"evidence_sha256": sha256(path.read_bytes()).hexdigest()}))
        return admission.verify_native_admission(path, now=now, pin_file=self.pin, distribution=self.dist, host=host)

    def test_complete_pinned_evidence_after_deadline_is_admitted(self):
        self.assertEqual(self.check(), [])

    def test_deadline_alone_is_insufficient(self):
        missing = admission.verify_native_admission(self.root / "none.json", now=AFTER, pin_file=self.pin)
        self.assertTrue(missing)
        self.assertEqual(admission.verify_native_admission(self.root / "none.json", now=AFTER), 
                         ["reviewed evidence or repository pin missing or unreadable"])

    def test_before_deadline_refused_even_with_complete_evidence(self):
        self.assertIn("publication-age gate closed", self.check(now=admission.PUBLICATION_AGE_UTC - timedelta(microseconds=1)))

    def test_unpinned_evidence_refused(self):
        self.check()
        self.pin.write_text(json.dumps({"evidence_sha256": "0" * 64}))
        path = self.root / "evidence.json"
        self.assertIn("evidence is not the reviewed, hash-pinned evidence",
                      admission.verify_native_admission(path, now=AFTER, pin_file=self.pin, distribution=self.dist))

    def test_each_requirement_is_enforced(self):
        cases = {
            "native build not verified": ("native_build", "verified", False),
            "dependency security review incomplete": ("dependency_security", "osv_findings", 1),
            "RC10 fixture parity not shown": ("parity", "rc10_sha256", "e" * 64),
            "build provenance incomplete": ("native_build", "provenance", {"workflow": "v6-native-review"}),
            "installed-wheel evidence incomplete": ("installed_wheel", "wheel_sha256", "f" * 64),
        }
        for message, (section, key, value) in cases.items():
            with self.subTest(message):
                changed = json.loads(json.dumps(self.evidence))
                changed[section][key] = value
                self.assertIn(message, self.check(changed))

    def test_tampered_installed_file_detected(self):
        self.module.write_bytes(b"tampered module!")
        self.assertTrue(any("differs from RECORD" in item for item in self.check()))

    def test_gate_stays_closed_without_context(self):
        with self.assertRaisesRegex(ValueError, "security gate"):
            _run("S0", False, None, None, rc10=True,
                 dataset=[SimpleNamespace(source="authorized-historical")])
        with self.assertRaisesRegex(ValueError, "refused"):
            with admission.historical_admission(self.root / "none.json", now=AFTER):
                pass
        with self.assertRaises(ValueError):
            admission.require_research_source("authorized-historical")

    def test_context_opens_and_closes(self):
        self.check()
        with admission.historical_admission(self.root / "evidence.json", now=AFTER, pin_file=self.pin,
                                            distribution=self.dist):
            admission.require_research_source("authorized-historical")
        with self.assertRaises(ValueError):
            admission.require_research_source("authorized-historical")

    def test_wrong_platform_abi_or_binary_is_refused(self):
        host = admission.host_target()
        for name, wrong in (("abi", {**host, "abi_tag": "cp399"}), ("python", {**host, "python_tag": "cp27"}),
                            ("cpu", {**host, "machine": "riscv64"})):
            with self.subTest(name):
                self.assertIn("wheel platform or Python ABI does not match this host", self.check(host=wrong))
        changed = json.loads(json.dumps(self.evidence))
        changed["installed_wheel"]["wheel_tag"] = "cp313-cp313-win32"
        self.assertIn("installed WHEEL tag differs from evidence", self.check(changed))
        changed = json.loads(json.dumps(self.evidence))
        changed["installed_wheel"]["binaries"][0].update(sha256="9" * 64, wheel_member_sha256="9" * 64)
        self.assertTrue(any("binary hash differs" in item for item in self.check(changed)))
        changed["installed_wheel"]["binaries"] = []
        self.assertIn("native binary evidence missing", self.check(changed))
        changed["installed_wheel"]["binaries"] = [{"path": "module.py", "sha256": "1" * 64}]
        self.assertIn("native binary not listed in installed RECORD", self.check(changed))

    def test_reference_wheel_and_unbound_binaries_are_never_admitted(self):
        for mutate in (lambda e: e["native_build"].update(reference_wheel_sha256=H, wheel_sha256=H),
                       lambda e: e["native_build"].update(build_kind="reference-pypi"),
                       lambda e: e["native_build"].pop("source_patch_sha256"),
                       lambda e: e["installed_wheel"]["binaries"][0].update(wheel_member_sha256="1" * 64)):
            changed = json.loads(json.dumps(self.evidence))
            mutate(changed)
            self.assertTrue(set(self.check(changed)) & {"native build not verified",
                                                          "installed-wheel evidence incomplete",
                                                          "native binary not listed in installed RECORD"})

    def test_s2_parity_is_never_claimed_without_evidence(self):
        for mutate in (lambda p: p.update(strategies_covered=["S0", "S1", "S2"]),
                       lambda p: p.update(s2_parity="verified"),
                       lambda p: p["scenarios"].update(s2_research="S2"),
                       lambda p: p["scenarios"].pop("gap_stop"),
                       lambda p: p["per_scenario"]["control"].update(rc10="e" * 64),
                       lambda p: p.update(strategies=["S0", "S1", "S2"], scenarios={"control": "S0"})):
            changed = json.loads(json.dumps(self.evidence))
            mutate(changed["parity"])
            self.assertIn("RC10 fixture parity not shown", self.check(changed))

    def test_expected_parity_matches_the_comparison_tool_exactly(self):
        import tools.v6_compare_rc10 as compare
        from azworxquant.v6.backtest import FIXTURE
        cases = compare.cases(FIXTURE.read_bytes())
        self.assertEqual({name: spec[0] for name, spec in cases.items()}, admission.EXPECTED_PARITY)
        self.assertNotIn("S2", set(admission.EXPECTED_PARITY.values()))

    def test_installed_contents_must_equal_the_reviewed_wheel(self):
        changed = json.loads(json.dumps(self.evidence))
        changed["installed_wheel"]["content_manifest_sha256"] = "5" * 64
        self.assertIn("installed package contents differ from the reviewed wheel", self.check(changed))
        self.module.write_bytes(b"tampered module!")  # also breaks RECORD integrity
        self.assertTrue(self.check())
    def test_tampered_native_binary_detected(self):
        self.binary.write_bytes(b"tampered native binary")
        self.assertTrue(any("differs from RECORD" in item for item in self.check()))

    def test_policy_holds_whether_or_not_repository_pin_exists(self):
        """Valid before and after a legitimate approval: no evidence, no admission, regardless of the pin."""
        missing = self.root / "absent.json"
        self.assertEqual(admission.verify_native_admission(missing, now=AFTER, distribution=self.dist),
                         ["reviewed evidence or repository pin missing or unreadable"])
        # Evidence that differs from whatever the real repository pin says is never admitted.
        self.check()
        real_pin = admission.PIN_FILE
        if real_pin.exists():
            pinned = json.loads(real_pin.read_text(encoding="utf-8")).get("evidence_sha256")
            self.assertNotEqual(pinned, sha256((self.root / "evidence.json").read_bytes()).hexdigest())
        unmet = admission.verify_native_admission(self.root / "evidence.json", now=AFTER, distribution=self.dist)
        self.assertTrue(set(unmet) & {"evidence is not the reviewed, hash-pinned evidence",
                                       "reviewed evidence or repository pin missing or unreadable"})


if __name__ == "__main__":
    unittest.main()
