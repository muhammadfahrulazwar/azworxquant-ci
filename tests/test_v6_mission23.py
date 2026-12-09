"""Official CPI capture, cutoff isolation, authenticated API and responsive UI."""
from contextlib import closing
from datetime import datetime, timezone
from importlib.util import find_spec
import json
import os
from pathlib import Path
import shutil
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from urllib.error import HTTPError, URLError

from azworxquant.v6 import macro_bls as bls, orchestrator
from test_v6_mission18 import Client, live

ACQUIRED = datetime(2026, 12, 9, tzinfo=timezone.utc)
LATER = datetime(2026, 12, 11, tzinfo=timezone.utc)
CALENDAR = b"""<table class="release-list"><tr><th>Reference Month</th></tr>
<tr><td>November 2026</td><td>Dec. 10, 2026</td><td>08:30 AM</td></tr>
<tr><td>May 2027</td><td>Jun. 10, 2027</td><td>08:30 AM</td></tr></table>"""


def fixture(value="337.476", prior="336.298", series="CUSR0000SA0"):
    rows = [{"year": "2026", "period": month, "value": number}
            for month, number in (("M10", value), ("M09", prior))]
    return json.dumps({"status": "REQUEST_SUCCEEDED", "Results": {"series": [{"seriesID": series, "data": rows}]}}).encode()


def offline_capture(path, raw=None, at=ACQUIRED):
    return bls.capture(path, next_fetch=lambda url: (raw or fixture()) if url == bls.BLS_ENDPOINT else CALENDAR,
                       clock=lambda: at)


class CaptureTests(unittest.TestCase):
    def test_series_identity_units_restart_and_knowledge_boundary(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / "macro-bls.sqlite"
            summary = offline_capture(path)
            self.assertEqual(summary["observations"], 2)
            before = bls.public_snapshot(path, "2026-12-08T23:59:59+00:00")
            self.assertIsNone(before["latest"])
            self.assertIsNone(before["next_scheduled"])
            report = bls.public_snapshot(path, ACQUIRED)
            self.assertEqual(report["latest"]["series"], "CUSR0000SA0")
            self.assertEqual(report["latest"]["unit"], "index 1982–84=100 (seasonally adjusted)")
            self.assertEqual(report["change"], "1.178")
            self.assertEqual(report["latest"]["source_sha256"], summary["source_sha256"])
            self.assertEqual(report["historical_eligible"], 0)
            self.assertIsNone(report["latest"]["published"])
            self.assertEqual(report["next_scheduled"]["scheduled"], "2026-12-10T13:30:00+00:00")
            self.assertEqual(bls.calendar_entries(CALENDAR)[1]["scheduled"], "2027-06-10T12:30:00+00:00")

    def test_revisions_preserve_original_and_missing_values_remain_explicit(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / "macro-bls.sqlite"
            offline_capture(path)
            offline_capture(path)
            with closing(sqlite3.connect(path)) as db:
                self.assertEqual(db.execute("SELECT count(*) FROM bls_capture_v1").fetchone()[0], 2)
            offline_capture(path, fixture("337.500", "-"), LATER)
            before = bls.public_snapshot(path, ACQUIRED)
            revised = bls.public_snapshot(path, LATER)
            self.assertEqual(before["latest"]["actual"], "337.476")
            self.assertEqual(revised["latest"]["actual"], "337.500")
            self.assertEqual(revised["latest"]["previous_vintage_value"], "337.476")
            self.assertIsNone(revised["previous"])
            self.assertIsNone(revised["change"])
            self.assertEqual(len(revised["history"]), 4)

    def test_wrong_series_malformed_rate_limit_and_timeout(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / "macro-bls.sqlite"
            for response in (fixture(series="CUSR0000SA0L1E"), fixture(value="NaN"), b'{"results":[]}',
                             b'{"status":"REQUEST_NOT_PROCESSED","message":["daily threshold"]}'):
                with self.subTest(response=response):
                    with self.assertRaises(ValueError):
                        offline_capture(path, response)
            self.assertFalse(path.exists())
        for error, label in ((HTTPError(bls.BLS_ENDPOINT, 429, "rate", {}, None), "rate_limited"),
                             (URLError(TimeoutError()), "timeout")):
            with patch("azworxquant.v6.macro_bls.build_opener") as opener:
                opener.return_value.open.side_effect = error
                with self.assertRaisesRegex(bls.AcquisitionError, label):
                    bls.fetch(bls.BLS_ENDPOINT)
                self.assertEqual(opener.return_value.open.call_count, 1)

    def test_calendar_unavailable_preserves_verified_series_without_retry(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / "macro-bls.sqlite"
            calls = []

            def exchange(url):
                calls.append(url)
                if url == bls.CALENDAR:
                    raise bls.AcquisitionError("rate_limited")
                return fixture()

            result = bls.capture(path, next_fetch=exchange, clock=lambda: ACQUIRED)
            self.assertEqual(calls, [bls.BLS_ENDPOINT, bls.CALENDAR])
            self.assertEqual(result["calendar_status"], "unavailable")
            self.assertIsNone(bls.public_snapshot(path, ACQUIRED)["next_scheduled"])

    def test_public_macro_preview_and_synthetic_council_isolation(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            path = root / "macro-bls.sqlite"
            offline_capture(path)
            view = bls.public_snapshot(path, ACQUIRED)
            self.assertEqual(bls.analyst_context(view, descriptive=True)["actual"], "337.476")
            self.assertNotIn("actual", bls.analyst_context(view))
            cfg = orchestrator.configuration({"dataset": "strategy-lab-aligned-v2", "max_cycles": 1})
            trace = orchestrator.run(root, cfg, sources={"public_macro": path})
            macro = next(r["output"]["payload"] for r in trace if r["stage"] == "macro")
            self.assertEqual(macro["public_bls"]["status"], "unavailable")
            council = next(r["output"] for r in trace if r["stage"] == "council")
            opinion = next(row for row in council["opinions"] if row["role"] == "MacroAnalyst")
            self.assertIn("CUSR0000SA0", opinion["summary"])
            self.assertNotIn("337.476", opinion["summary"])
            self.assertEqual(trace[-1]["output"]["completed_cycles"], 1)

    def test_capture_hash_mismatch_fails_closed(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / "macro-bls.sqlite"
            offline_capture(path)
            with closing(sqlite3.connect(path)) as db, db:
                db.execute("UPDATE bls_capture_v1 SET raw=?", (fixture("100.00"),))
            with self.assertRaisesRegex(ValueError, "integrity"):
                bls.public_snapshot(path, ACQUIRED)


class PublicTerminalTests(unittest.TestCase):
    def populate(self, root):
        folder = root / "jobs"
        folder.mkdir()
        path = folder / "macro-bls.sqlite"
        if source := os.getenv("AQ_M23_BLS"):
            shutil.copyfile(source, path)
        else:
            offline_capture(path, at=datetime(2025, 11, 12, tzinfo=timezone.utc),
                            raw=fixture().replace(b"2026", b"2025"))

    def test_authenticated_observed_api_keeps_synthetic_summary_separate(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            self.populate(root)
            with live(root) as (origin, token):
                client = Client(origin)
                self.assertEqual(client.call("/macro/public")[0], 401)
                client.login(token)
                status, data = client.call("/macro/public")
                self.assertEqual(status, 200)
                self.assertEqual(data["analyst"]["status"], "descriptive-only")
                self.assertEqual(data["latest"]["kind"], "observed")
                self.assertEqual(client.call("/macro/public?as_of=2025-01-01T00:00:00Z")[1]["historical_eligible"], 0)
                self.assertIsNone(client.call("/macro/public?as_of=2025-01-01T00:00:00Z")[1]["latest"])
                synthetic = client.call("/macro/summary")[1]
                self.assertEqual(synthetic["observations"]["CPIAUCSL"]["kind"], "synthetic")

    def test_bls_observed_desktop_and_mobile(self):
        bundle, license_path = os.getenv("AQ_LIGHTWEIGHT_BUNDLE"), os.getenv("AQ_LIGHTWEIGHT_LICENSE")
        if not (bundle and license_path and find_spec("playwright")):
            if os.getenv("AQ_REQUIRE_BROWSER") == "1":
                self.fail("mandatory browser assets missing")
            self.skipTest("browser assets unavailable")
        from playwright.sync_api import expect, sync_playwright

        with TemporaryDirectory() as temp, sync_playwright() as playwright:
            root = Path(temp)
            self.populate(root)
            options = {"channel": os.environ["AQ_PLAYWRIGHT_CHANNEL"]} if os.getenv("AQ_PLAYWRIGHT_CHANNEL") else {}
            with live(root, ("--bundle", bundle, "--license", license_path)) as (origin, token), playwright.chromium.launch(**options) as browser:
                page = browser.new_page(timezone_id="Asia/Jakarta", viewport={"width": 1440, "height": 1000})
                errors = []
                page.on("pageerror", lambda error: errors.append(str(error)))
                page.goto(origin + "/#" + token)
                page.get_by_role("link", name="Macro Intelligence", exact=True).click()
                expect(page.get_by_text("337.476", exact=True).first).to_be_visible()
                expect(page.get_by_role("row").filter(has_text="Next scheduled release")).to_be_visible()
                expect(page.get_by_role("columnheader", name="Asia/Jakarta", exact=True)).to_be_visible()
                expect(page.get_by_text("Observed public data", exact=False)).to_be_visible()
                expect(page.get_by_text("Synthetic development evidence", exact=False)).to_be_visible()
                for label, width, height in (("desktop", 1440, 1000), ("mobile", 390, 844)):
                    page.set_viewport_size({"width": width, "height": height})
                    self.assertTrue(page.evaluate("document.documentElement.scrollWidth <= innerWidth"))
                    if folder := os.getenv("AQ_M23_SCREENSHOTS"):
                        dest = Path(folder)
                        dest.mkdir(parents=True, exist_ok=True)
                        page.screenshot(path=dest / f"bls-{label}.png", full_page=True)
                self.assertFalse(errors)
