"""Economic release evidence, event cutoffs and Terminal integration."""
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from azworxquant.v6 import economic_events as events, macro_bls, orchestrator, research_evidence, strategy_lab
from test_v6_mission18 import Client, live
from test_v6_mission23 import ACQUIRED, offline_capture


class EconomicEventsTests(unittest.TestCase):
    def test_exact_match_separates_archive_observation_and_eligibility(self):
        reading = {"series": macro_bls.BLS_SERIES, "unit": macro_bls.UNIT, "period": "2024-01-01",
                   "value": "309.698", "acquired": "2026-12-08T00:00:00Z"}
        archive = {**reading, "vintage": "revision", "acquired": "2026-12-09T00:00:00Z",
                   "published": "2026-02-13T13:30:00Z"}
        self.assertFalse(events.match_vintage(reading, archive, reading["acquired"])["available"])
        result = events.match_vintage(reading, archive, archive["acquired"])
        self.assertTrue(result["available"])
        self.assertFalse(result["historical_eligible"])
        self.assertEqual(result["first_verifiable_at"], "2026-12-09T00:00:00+00:00")
        for wrong in ({"series": "CUUR0000SA0"}, {"value": "309.697"}, {"period": "2024-02-01"}, {"unit": "%"}):
            with self.assertRaises(ValueError):
                events.match_vintage(reading, {**archive, **wrong}, archive["acquired"])

    def test_official_revision_matches_and_restarts(self):
        if not (source := os.getenv("AQ_M24_BLS")):
            self.skipTest("official workbook capture unavailable")
        path = Path(source)
        before = macro_bls.public_snapshot(path, "2026-12-08T20:00:00Z")
        after = macro_bls.public_snapshot(path, "2026-12-10T00:00:00Z")
        self.assertFalse(any("revision_match" in row for row in before["history"]))
        rows = [r["revision_match"] for r in after["history"] if "revision_match" in r]
        self.assertEqual(len(rows), 23)
        self.assertTrue(all(not r["historical_eligible"] and r["documented_publication"] is None for r in rows))
        self.assertEqual(after["historical_eligible"], 0)

    def test_calendar_transitions_distinguish_schedule_from_release(self):
        instant = "2026-12-09T14:00:00Z"
        later = "2026-12-09T15:00:00Z"
        self.assertEqual(events.calendar_state(cutoff=instant, scheduled=later), "scheduled")
        self.assertEqual(events.calendar_state(cutoff=later, scheduled=instant), "unavailable")
        self.assertEqual(events.calendar_state(cutoff=later, scheduled=instant, published=later), "delayed")
        self.assertEqual(events.calendar_state(cutoff=later, published=later), "published")
        self.assertEqual(events.calendar_state(cutoff=later, published=later, revised=True), "revised")
        self.assertEqual(events.calendar_state(cutoff=later, cancelled=True), "cancelled")

    def test_window_results_and_cutoff(self):
        _, sessions = strategy_lab.fixture()
        report = events.analyze_synthetic(sessions[0], "2026-01-12T14:06:00Z",
                                          "2026-01-12T14:13:00Z")
        windows = {r["minutes"]: r for r in report["windows"]}
        self.assertEqual(windows[5]["samples"], 6)
        self.assertAlmostEqual(float(windows[5]["return_pct"]), -0.0224973)
        self.assertEqual(windows[5]["spread_change_usd"], "0.00")
        self.assertEqual(windows[15]["status"], "pending_at_cutoff")
        self.assertNotIn("return_pct", windows[15])
        with self.assertRaises(ValueError):
            events.analyze_synthetic(sessions[1], sessions[1].start, sessions[1].end)

    def test_aligned_macroanalyst_uses_only_known_synthetic_revisions(self):
        with TemporaryDirectory() as tmp:
            cfg = orchestrator.configuration({"dataset": research_evidence.DATASET, "max_cycles": 1})
            trace = orchestrator.run(Path(tmp), cfg)
            macro = next(r["output"]["payload"] for r in trace if r["stage"] == "macro")
            event = macro["economic_event"]
            self.assertEqual(event["vintages"], ("initial", "revision"))
            self.assertEqual(event["classification"], "delayed")
            self.assertIsNone(event["surprise"])
            self.assertEqual(event["windows"][-1]["status"], "pending_at_cutoff")
            self.assertEqual(trace[-1]["output"]["completed_cycles"], 1)

    def test_authenticated_api_and_responsive_event_workflow(self):
        import shutil
        from importlib.util import find_spec

        bundle, license_path = os.getenv("AQ_LIGHTWEIGHT_BUNDLE"), os.getenv("AQ_LIGHTWEIGHT_LICENSE")
        browser = bool(bundle and license_path and find_spec("playwright"))
        if not browser and os.getenv("AQ_REQUIRE_BROWSER") == "1":
            self.fail("mandatory browser assets unavailable")
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "jobs").mkdir()
            db = root / "jobs/macro-bls.sqlite"
            if source := os.getenv("AQ_M24_BLS"):
                shutil.copyfile(source, db)
            else:
                offline_capture(db, at=ACQUIRED.replace(year=2025), raw=b'{"status":"REQUEST_SUCCEEDED","Results":{"series":[{"seriesID":"CUSR0000SA0","data":[{"year":"2025","period":"M01","value":"318.961"}]}]}}')
            args = ("--bundle", bundle, "--license", license_path) if browser else ()
            with live(root, args) as (origin, token):
                client = Client(origin)
                self.assertEqual(client.call("/macro/events")[0], 401)
                if browser:
                    self.check_browser(origin, token)
                else:
                    client.login(token)
                    self.assertEqual(client.call("/macro/event-research?windows=1")[0], 422)
                    self.assertEqual(client.call("/macro/events")[1]["historical_analysis"], "unavailable")

    def check_browser(self, origin, token):
        from playwright.sync_api import expect, sync_playwright

        launch = {"channel": os.environ["AQ_PLAYWRIGHT_CHANNEL"]} if os.getenv("AQ_PLAYWRIGHT_CHANNEL") else {}
        with sync_playwright() as playwright, playwright.chromium.launch(**launch) as browser:
            page = browser.new_page(timezone_id="Asia/Jakarta", viewport={"width": 1440, "height": 1000})
            errors = []
            page.on("pageerror", lambda error: errors.append(str(error)))
            page.goto(origin + "/#" + token)
            page.get_by_role("link", name="Economic Calendar & Event Research").click()
            expect(page.get_by_role("heading", name="Upcoming releases")).to_be_visible()
            expect(page.get_by_text("pending_at_cutoff", exact=True)).to_be_visible()
            expect(page.locator(".chart canvas").first).to_be_visible()
            page.get_by_label("Filter by state").select_option("cancelled")
            expect(page.get_by_text("No events match the selected filters.")).to_be_visible()
            page.get_by_label("Filter by state").select_option("all")
            page.get_by_label("Research windows").select_option("5")
            expect(page.get_by_text("6/6", exact=True)).to_have_count(1)
            page.get_by_label("Research windows").select_option("all")
            expect(page.get_by_text("pending_at_cutoff", exact=True)).to_be_visible()
            for tag, width, height in (("desktop", 1440, 1000), ("mobile", 390, 844)):
                page.set_viewport_size({"width": width, "height": height})
                self.assertTrue(page.evaluate("document.documentElement.scrollWidth <= innerWidth"))
                if location := os.getenv("AQ_M24_SCREENSHOTS"):
                    folder = Path(location)
                    folder.mkdir(parents=True, exist_ok=True)
                    page.screenshot(path=folder / f"economic-events-{tag}.png", full_page=True)
            self.assertFalse(errors)
