"""Mission 14 pilot: both admission gates fail closed and no approval is fabricated."""
from datetime import datetime, timedelta, timezone
import importlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from azworxquant.market_data.core import checksum
import azworxquant.v6.dashboard as dash
from azworxquant.v6.runtime import build_fixture_ledger
import tools.mission14_pilot as pilot


def _receipt(**over):
    base = {"sha256": pilot.NORMALIZED_SHA256, "rights_ref": pilot.RIGHTS_REF,
            "rights_scope": "local-research-and-retention", "provider": pilot.PROVIDER,
            "feed": pilot.FEED, "approved_by": None, "reviewed_at": None, "permission_evidence": None}
    base.update(over)
    return base


class PilotGateTests(unittest.TestCase):
    def write(self, body):
        path = Path(self.enterContext(tempfile.TemporaryDirectory())) / "approval.json"
        path.write_text(json.dumps(body), encoding="utf-8")
        return path

    def test_native_gate_closed_until_exact_instant(self):
        before = pilot.NATIVE_GATE_UTC - timedelta(microseconds=1)
        self.assertEqual(pilot.native_gate(before)["status"], "CLOSED")
        self.assertEqual(pilot.native_gate(pilot.NATIVE_GATE_UTC)["status"], "PASS")
        self.assertEqual(pilot.NATIVE_GATE_UTC.isoformat(), "2026-12-10T03:08:15.108030+00:00")

    def test_unsigned_or_missing_receipt_is_closed(self):
        self.assertEqual(pilot.approval_gate(None)["status"], "CLOSED")
        self.assertEqual(pilot.approval_gate(self.write(_receipt()))["status"], "CLOSED")
        partial = _receipt(approved_by="owner", reviewed_at="2026-12-01T00:00:00Z")
        self.assertEqual(pilot.approval_gate(self.write(partial))["status"], "CLOSED")

    def test_receipt_must_bind_dataset(self):
        signed = _receipt(approved_by="o", reviewed_at="2026-12-01T00:00:00Z", permission_evidence="e")
        self.assertEqual(pilot.approval_gate(self.write(signed))["status"], "PASS")
        self.assertEqual(pilot.approval_gate(self.write({**signed, "sha256": "0" * 64}))["status"], "CLOSED")
        future = (datetime.now(timezone.utc) + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
        self.assertEqual(pilot.approval_gate(self.write({**signed, "reviewed_at": future}))["status"], "CLOSED")

    def test_run_refuses_while_any_gate_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            args = pilot.argparse.Namespace(approval=None, workdir=Path(tmp), native_evidence=None, rc10_python=None)
            self.assertEqual(pilot.run(args), 2)
            self.assertEqual(list(Path(tmp).iterdir()), [])

class DashboardGateBrowserTests(unittest.TestCase):
    def test_admission_gate_table_renders_in_real_browser(self):
        # Real gate states at the exact publication-age instant: approval CLOSED, age PASS, evidence CLOSED.
        gates = pilot.gates(None, now=pilot.NATIVE_GATE_UTC)
        expected = [("human-owner-approval", "CLOSED"), ("native-rc10-publication-age", "PASS"),
                    ("native-rc10-admission-evidence", "CLOSED")]
        self.assertEqual([(g["gate"], g["status"]) for g in gates], expected)
        bundle = b"window.LightweightCharts={createChart:()=>({addSeries:()=>({setData:()=>{}}),timeScale:()=>({fitContent:()=>{}})}),createSeriesMarkers:()=>({setMarkers:()=>{}}),CandlestickSeries:'c',LineSeries:'l'};"
        lic = b"Apache-2.0"
        with tempfile.TemporaryDirectory() as tmp:
            ledger = Path(tmp) / "ledger.sqlite"
            seeded = build_fixture_ledger(ledger)
            with patch.multiple(dash, BUNDLE_SHA256=checksum(bundle), LICENSE_SHA256=checksum(lic)):
                html_text = dash.render(ledger, seeded["runs"]["S0:window-a:holdout"], bundle, lic,
                                        admission_gates=gates).decode("utf-8")
        require = os.environ.get("AQ_REQUIRE_BROWSER") == "1"
        try:
            sync_playwright = importlib.import_module("playwright.sync_api").sync_playwright
        except ImportError:
            if require:
                raise
            self.skipTest("playwright not installed")
        with sync_playwright() as p:
            browser = None
            channel = os.environ.get("AQ_PLAYWRIGHT_CHANNEL")
            if require:
                options = ({"channel": channel} if channel else {},)
            else:
                options = ({"channel": "msedge"}, {"channel": "chrome"}, {})
            for kwargs in options:
                try:
                    browser = p.chromium.launch(**kwargs)
                    break
                except Exception:
                    if require:
                        raise
                    continue
            if browser is None:
                if require:
                    raise RuntimeError("No Playwright browser executable available")
                self.skipTest("No Playwright browser executable available")
            page = browser.new_page()
            page.set_content(html_text)
            self.assertEqual(page.get_attribute("html", "data-ready"), "true")
            rows = page.locator("#operator-gates tr")
            self.assertEqual(rows.count(), 3)
            for index, (gate, status) in enumerate(expected):
                cells = rows.nth(index).locator("td")
                self.assertEqual(cells.nth(0).inner_text(), gate)
                self.assertEqual(cells.nth(1).inner_text(), status)
            browser.close()

if __name__ == "__main__":
    unittest.main()
