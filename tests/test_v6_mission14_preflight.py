"""Preflight: evidence generation round-trip and full pilot orchestration, synthetic/mocked inputs only."""
import base64
from datetime import timedelta
from hashlib import sha256
from importlib import metadata
import json
from pathlib import Path
import tempfile
import unittest
import zipfile
from unittest.mock import patch
from azworxquant.v6 import admission
import tools.mission14_pilot as pilot
import tools.native_evidence as native


def _rh(data: bytes) -> str:
    return "sha256=" + base64.urlsafe_b64encode(sha256(data).digest()).rstrip(b"=").decode()


class EvidenceGenerationTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        site = self.root / "site"
        info = site / "nautilus_trader-2.0.0rc10.dist-info"
        info.mkdir(parents=True)
        (site / "m.py").write_bytes(b"module")
        (site / "core.so").write_bytes(b"binary")
        host = admission.host_target()
        plat = {"win": "win_amd64", "linux": "manylinux_2_17_" + host["machine"],
                "macosx": "macosx_11_0_" + host["machine"]}[host["family"]]
        self.tag = f"{host['python_tag']}-{host['abi_tag']}-{plat}"
        (info / "METADATA").write_text("Metadata-Version: 2.1\nName: nautilus_trader\nVersion: 2.0.0rc10\n")
        (info / "WHEEL").write_text(f"Wheel-Version: 1.0\nTag: {self.tag}\n")
        self.meta = "Metadata-Version: 2.1\nName: nautilus_trader\nVersion: 2.0.0rc10\n"
        self.wheel_text = f"Wheel-Version: 1.0\nTag: {self.tag}\n"
        (info / "METADATA").write_bytes(self.meta.encode())
        (info / "WHEEL").write_bytes(self.wheel_text.encode())
        (info / "RECORD").write_text(f"m.py,{_rh(b'module')},6\ncore.so,{_rh(b'binary')},6\n"
                                     f"nautilus_trader-2.0.0rc10.dist-info/METADATA,{_rh(self.meta.encode())},1\n"
                                     f"nautilus_trader-2.0.0rc10.dist-info/WHEEL,{_rh(self.wheel_text.encode())},1\n"
                                     "nautilus_trader-2.0.0rc10.dist-info/RECORD,,\n")
        self.dist = metadata.PathDistribution(info)
        # Synthetic "audited rebuild" build-evidence artifact.
        self.build_dir = self.root / "evidence"
        (self.build_dir / "wheels").mkdir(parents=True)
        self.wheel = self.build_dir / "wheels" / "nautilus_trader-2.0.0rc10-test.whl"
        with zipfile.ZipFile(self.wheel, "w") as archive:
            archive.writestr("nautilus_trader-2.0.0rc10.dist-info/WHEEL", self.wheel_text)
            archive.writestr("nautilus_trader-2.0.0rc10.dist-info/METADATA", self.meta)
            archive.writestr("nautilus_trader-2.0.0rc10.dist-info/RECORD", "wheel record")
            archive.writestr("m.py", b"module")
            archive.writestr("core.so", b"binary")
        self.wheel_hash = sha256(self.wheel.read_bytes()).hexdigest()
        (self.build_dir / "wheel-sha256.txt").write_text(f"{self.wheel_hash}  wheels/{self.wheel.name}\n")
        (self.build_dir / "source.txt").write_text("a" * 40 + "\n")
        (self.build_dir / "source.patch").write_text("patch")
        (self.build_dir / "Cargo.lock").write_text("lock")
        (self.build_dir / "source-sbom.cdx.json").write_text(json.dumps({"components": [
            {"properties": [{"name": "aq:license-expression", "value": "MIT"}]}]}))
        (self.build_dir / "source-osv.json").write_text(json.dumps([{"name": "x", "version": "1", "advisories": []}]))
        for name in admission.REQUIRED_PROVENANCE:
            path = self.build_dir / name
            if not path.exists():
                path.write_text("evidence " + name)
        (self.build_dir / "candidate-parity.txt").write_text("V1/RC10 parity verified across 7 deterministic fixture scenarios\n")
        (self.build_dir / "installed-wheel.txt").write_text("Installed extension matches candidate wheel: x\n")
        self.v1, self.rc = self.root / "v1.json", self.root / "rc.json"
        self.write_results()

    def write_results(self, rc_pnl="1.00", drop=None):
        def rows(engine, pnl):
            return {name: {"engine": engine, "strategy": strategy, "net_pnl_usd": pnl, "cash_usd": "2.00"}
                    for name, strategy in admission.EXPECTED_PARITY.items() if name != drop}
        self.v1.write_text(json.dumps(rows("v1", "1.00")))
        self.rc.write_text(json.dumps(rows("rc10", rc_pnl)))

    def build(self, **over):
        args = dict(build_dir=self.build_dir, wheel=self.wheel, reviewed_by="synthetic reviewer",
                    reviewed_at="2026-12-10T05:00:00Z", parity_v1=self.v1, parity_rc10=self.rc,
                    distribution=self.dist, reference_hash="9" * 64,
                    workflow_run_id="123456789", workflow_commit="c" * 40)
        args.update(over)
        return native.build(**args)

    def test_generated_evidence_is_admitted_only_when_pinned_and_after_deadline(self):
        evidence = self.build()
        self.assertEqual(evidence["native_build"]["build_kind"], "audited-rebuild")
        self.assertNotEqual(evidence["native_build"]["wheel_sha256"], evidence["native_build"]["reference_wheel_sha256"])
        path = self.root / "evidence.json"
        path.write_text(json.dumps(evidence, sort_keys=True))
        pin = self.root / "pin.json"
        after = admission.PUBLICATION_AGE_UTC + timedelta(seconds=1)
        kw = dict(now=after, pin_file=pin, distribution=self.dist)
        self.assertIn("reviewed evidence or repository pin missing or unreadable",
                      admission.verify_native_admission(path, **kw))
        pin.write_text(json.dumps({"evidence_sha256": sha256(path.read_bytes()).hexdigest()}))
        self.assertEqual(admission.verify_native_admission(path, **kw), [])
        self.assertIn("publication-age gate closed", admission.verify_native_admission(
            path, now=admission.PUBLICATION_AGE_UTC - timedelta(seconds=1), pin_file=pin, distribution=self.dist))

    def test_reference_wheel_is_refused(self):
        with self.assertRaisesRegex(ValueError, "reference wheel cannot be admitted"):
            self.build(reference_hash=self.wheel_hash)

    def test_wheel_must_be_the_reviewed_build_artifact(self):
        other = self.build_dir / "wheels" / "other.whl"
        other.write_bytes(b"not the reviewed wheel")
        with self.assertRaisesRegex(ValueError, "not the one recorded"):
            self.build(wheel=other)

    def test_installed_binary_must_match_reviewed_wheel(self):
        (self.root / "site" / "core.so").write_bytes(b"swapped!")
        with self.assertRaises(ValueError):  # RECORD hash or wheel-member comparison fails
            self.build()

    def test_generator_refuses_bad_inputs_and_never_writes_a_pin(self):
        with self.assertRaisesRegex(ValueError, "reviewer"):
            self.build(reviewed_by=" ")
        (self.build_dir / "source.txt").write_text("abc")
        with self.assertRaisesRegex(ValueError, "revision"):
            self.build()
        (self.build_dir / "source.txt").write_text("a" * 40)
        self.write_results(rc_pnl="9.00")
        with self.assertRaisesRegex(ValueError, "parity"):
            self.build()
        self.write_results(drop="gap_stop")
        with self.assertRaisesRegex(ValueError, "expected fixture set"):
            self.build()
        self.assertNotIn("PIN_FILE", Path(native.__file__).read_text(encoding="utf-8").split("def main")[0].replace(
            "NATIVE_ADMISSION_PIN.json", ""))

    def test_installed_package_must_equal_reviewed_wheel_contents_and_provenance(self):
        evidence = self.build()
        self.assertEqual(evidence["parity"]["strategies_covered"], ["S0", "S1"])
        self.assertEqual(evidence["parity"]["s2_parity"], "not-covered-research-only")
        self.assertEqual(set(evidence["native_build"]["provenance"]["files"]), set(admission.REQUIRED_PROVENANCE))
        (self.root / "site" / "m.py").write_bytes(b"swapped")
        with self.assertRaises(ValueError):
            self.build()

    def test_extra_installed_file_or_missing_provenance_is_refused(self):
        with zipfile.ZipFile(self.wheel, "a") as archive:
            archive.writestr("extra.py", b"x")
        (self.build_dir / "wheel-sha256.txt").write_text(f"{sha256(self.wheel.read_bytes()).hexdigest()}  wheels/{self.wheel.name}\n")
        with self.assertRaisesRegex(ValueError, "contents differ"):
            self.build()

    def test_missing_workflow_provenance_is_refused(self):
        with self.assertRaisesRegex(ValueError, "provenance"):
            self.build(workflow_run_id="abc")
        (self.build_dir / "rustc.txt").unlink()
        with self.assertRaises(OSError):
            self.build()

    def test_pilot_forwards_native_exact_config_without_touching_risk_limits(self):
        from decimal import Decimal
        from azworxquant.v6.assumptions import Assumptions
        cfg = pilot.SIMULATION_CONFIG
        self.assertEqual(cfg["settlement"], "native-exact")
        self.assertFalse({"max_notional", "max_spread", "max_loss", "max_drawdown", "max_trade_risk"} & set(cfg))
        parsed = {k: v if k == "settlement" else Decimal(v) for k, v in cfg.items()}
        defaults = Assumptions()
        built = Assumptions(price_precision=6, **parsed)
        for limit in ("max_notional", "max_spread", "max_loss", "max_drawdown", "max_trade_risk"):
            self.assertEqual(getattr(built, limit), getattr(defaults, limit))
        with self.assertRaises(ValueError):  # the omitted config would fail on 6-decimal prices
            Assumptions(price_precision=6)

    def test_real_requirements_reference_pin_is_parsed(self):
        self.assertEqual(len(native.reference_wheel_hash()), 64)

class PilotOrchestrationTests(unittest.TestCase):
    def test_full_run_sequence_with_mocked_subprocesses(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        normalized = root / "normalized"
        (normalized / "pilot").mkdir(parents=True)
        (normalized / "normalized.csv").write_text("x")
        manifest = {"provider": "p", "sha256": "s", "approved_by": None, "approval_sha256": None,
                    "instrument_spec_ref": None}
        (normalized / "pilot" / "MANIFEST_TEMPLATE.json").write_text(json.dumps(manifest))
        approval = root / "approval.json"
        approval.write_text(json.dumps({"approved_by": "synthetic-owner"}))
        calls = []

        def fake_run(command, **kwargs):
            calls.append([str(part) for part in command])
            joined = " ".join(map(str, command))
            if "tick_import" in joined:
                return str(root / "datasets" / "s") + "\n"
            if "azworxquant.v6.historical" in joined:
                scope = "hold" if "--holdout" in command else "dev"
                rows = [{"id": f"{scope}-{s}-{n}", "scenario": n, "strategy": s}
                        for s in ("S0", "S1", "S2") for n in ("baseline", "spread_x2")]
                return json.dumps(rows if scope == "dev" else rows[::2])
            return "forecast stored\n"

        passed = [{"gate": g, "status": "PASS", "detail": ""} for g in ("a", "b", "c")]
        args = pilot.argparse.Namespace(
            approval=approval, normalized_dir=normalized, workdir=root / "work", split="2026-11-02T14:30:00Z",
            instrument_spec_ref="synthetic-spec", rc10_python=Path("rc10py"), ai_python=Path("aipy"),
            chronos_src=Path("csrc"), chronos_model=Path("cmodel"), native_evidence=root / "ev.json")
        with patch.object(pilot, "gates", return_value=passed), patch.object(pilot, "_run", side_effect=fake_run):
            self.assertEqual(pilot.run(args), 0)
        modules = [c for c in calls if "-m" in c]
        self.assertEqual(len(calls), 1 + 2 + 3)  # import, dev + holdout, one baseline forecast per strategy
        self.assertIn("azworxquant.v6.tick_import", modules[0])
        self.assertTrue(all("--native-evidence" in c and "--config" in c for c in calls[1:3]))
        self.assertEqual(json.loads((root / "work" / "assumptions.json").read_text()), pilot.SIMULATION_CONFIG)
        self.assertIn("--holdout", calls[2])
        self.assertTrue(all("azworxquant.v6.prediction" in c and "--model" in c for c in calls[3:]))
        written = json.loads(next((root / "work").glob("pilot-summary-*.json")).read_text())
        self.assertEqual(len(written["development_runs"]), 6)
        self.assertEqual(len(written["predictions"]), 3)
        sent = json.loads((root / "work" / "manifest.json").read_text())
        self.assertEqual(sent["approved_by"], "synthetic-owner")
        self.assertEqual(sent["instrument_spec_ref"], "synthetic-spec")

    def test_any_single_closed_gate_blocks_everything(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        for closed in range(3):
            state = [{"gate": str(i), "status": "CLOSED" if i == closed else "PASS", "detail": ""} for i in range(3)]
            args = pilot.argparse.Namespace(approval=None, workdir=root / f"w{closed}", native_evidence=None,
                                            rc10_python=None)
            with patch.object(pilot, "gates", return_value=state), patch.object(pilot, "_run") as runner:
                self.assertEqual(pilot.run(args), 2)
                runner.assert_not_called()
            self.assertFalse((root / f"w{closed}").exists())


if __name__ == "__main__":
    unittest.main()
