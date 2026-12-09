"""Archive ledger, restart-safe prospective capture and authenticated Terminal."""
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from azworxquant.market_data.core import GateBlocked, QualityError
from azworxquant.v6 import macro_bls, market_captures as market, prospective_cpi
from test_v6_mission18 import Client, live
from test_v6_mission23 import ACQUIRED, offline_capture, fixture

RELEASE = datetime(2026, 12, 10, 13, 30, tzinfo=timezone.utc)
PERIOD = "2026-11-01"


class MarketTests(unittest.TestCase):
    def test_fixture_months_are_incremental_verified_and_idempotent(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            first = market.ingest(root, "2025-02", fixture=True)
            self.assertEqual(first["candles"], 672)
            self.assertEqual(market.ingest(root, "2025-02", fixture=True)["status"], "already_captured")
            self.assertEqual(market.ingest(root, "2025-03", fixture=True)["candles"], 744)
            read = market.snapshot(root)
            self.assertEqual(read["latest"]["volume"], "0.125")
            self.assertEqual(read["latest"]["close_time"], "2025-04-01T00:00:00Z")
            self.assertIsNone(read["bid"])
            self.assertEqual(len(read["history"]), 2)
            self.assertEqual(market.snapshot(root, "binance_vision")["status"], "unavailable")
            with closing(sqlite3.connect(root / "market-candles.sqlite")) as db, db:
                db.execute("UPDATE captures SET payload_sha='wrong'")
            with self.assertRaisesRegex(QualityError, "provenance"):
                market.snapshot(root)

    def test_external_access_gate_and_event_isolation(self):
        with TemporaryDirectory() as temp, patch.dict(os.environ, {"AQ_ARCHIVE_PURPOSE": ""}):
            root = Path(temp)
            with self.assertRaises(GateBlocked):
                market.ingest(root, "2025-02")
            self.assertFalse((root / "market-candles.sqlite").exists())
        self.assertFalse(market.event_eligibility({"kind": "synthetic"}, {"kind": "observed"})["eligible"])


class ProspectiveTests(unittest.TestCase):
    def test_early_and_restart_keep_first_success(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / "macro-bls.sqlite"
            offline_capture(path)
            def forbidden(_):
                self.fail("unexpected network request")
            early = prospective_cpi.poll(path, PERIOD, clock=lambda: ACQUIRED, exchange=forbidden)
            self.assertEqual(early["status"], "before_release")
            body = json.loads(fixture())
            body["Results"]["series"][0]["data"].insert(0, {"year": "2026", "period": "M11", "value": "338.123"})
            clock = iter([RELEASE, RELEASE + timedelta(seconds=5)])
            first = prospective_cpi.poll(path, PERIOD, clock=lambda: next(clock), exchange=lambda _: json.dumps(body).encode())
            self.assertEqual(first["first_observed_at"], "2026-12-10T13:30:05.000000+00:00")
            self.assertEqual(first["baseline"]["value"], "337.476")
            self.assertFalse(first["historical_eligible"])
            restored = prospective_cpi.poll(path, PERIOD, clock=lambda: RELEASE + timedelta(minutes=2), exchange=forbidden)
            self.assertEqual(restored["first_observed_at"], first["first_observed_at"])
            self.assertEqual(restored["requests"], 0)

    def test_timeout_rate_limit_and_budget_survive_restart(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / "macro-bls.sqlite"
            offline_capture(path)
            def unavailable(_):
                raise macro_bls.AcquisitionError("timeout")
            for minute in range(prospective_cpi.ATTEMPT_LIMIT):
                at = RELEASE + timedelta(minutes=minute)
                result = prospective_cpi.poll(path, PERIOD, clock=lambda: at, exchange=unavailable)
                self.assertEqual(result["status"], "timeout")
                self.assertEqual(result["requests"], 1)
            closed = prospective_cpi.poll(path, PERIOD, clock=lambda: RELEASE + timedelta(minutes=9), exchange=unavailable)
            self.assertEqual(closed["status"], "request_budget_exhausted")
            self.assertEqual(closed["requests"], 0)

    def test_rate_limit_stops_subsequent_invocations(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / "macro-bls.sqlite"
            offline_capture(path)
            def rejected(_):
                raise macro_bls.AcquisitionError("rate_limited")
            first = prospective_cpi.poll(path, PERIOD, clock=lambda: RELEASE, exchange=rejected)
            self.assertEqual(first["status"], "rate_limited")
            again = prospective_cpi.poll(path, PERIOD, clock=lambda: RELEASE + timedelta(minutes=1),
                                         exchange=lambda _: self.fail("retried a rate-limited release"))
            self.assertEqual(again, {"status": "rate_limit_stop", "requests": 0})


class TerminalTests(unittest.TestCase):
    def test_authenticated_market_and_responsive_chart(self):
        from importlib.util import find_spec

        bundle, license_path = os.getenv("AQ_LIGHTWEIGHT_BUNDLE"), os.getenv("AQ_LIGHTWEIGHT_LICENSE")
        enabled = bool(bundle and license_path and find_spec("playwright"))
        if not enabled and os.getenv("AQ_REQUIRE_BROWSER") == "1":
            self.fail("browser assets unavailable")
        with TemporaryDirectory() as temp:
            args = ("--bundle", bundle, "--license", license_path) if enabled else ()
            with live(Path(temp), args) as (origin, token):
                client = Client(origin)
                self.assertEqual(client.call("/market/captures")[0], 401)
                if enabled:
                    self.browser(origin, token)
                else:
                    client.login(token)
                    self.assertEqual(client.call("/market/fixture-capture", {"month": "2025-02"})[0], 200)
                    self.assertEqual(len(client.call("/market/captures")[1]["candles"]), 672)

    def browser(self, origin, token):
        from playwright.sync_api import expect, sync_playwright

        options = {"channel": os.environ["AQ_PLAYWRIGHT_CHANNEL"]} if os.getenv("AQ_PLAYWRIGHT_CHANNEL") else {}
        with sync_playwright() as p, p.chromium.launch(**options) as browser:
            page = browser.new_page(timezone_id="Asia/Jakarta", viewport={"width": 1440, "height": 1000})
            page.goto(origin + "/#" + token)
            page.get_by_role("link", name="Market Data", exact=True).click()
            page.get_by_role("button", name="Capture synthetic month").click()
            expect(page.locator(".chart canvas").first).to_be_visible()
            expect(page.get_by_text("0.125", exact=True)).to_be_visible()
            for label, width, height in (("desktop", 1440, 1000), ("mobile", 390, 844)):
                page.set_viewport_size({"width": width, "height": height})
                self.assertTrue(page.evaluate("document.documentElement.scrollWidth <= innerWidth"))
                if output := os.getenv("AQ_M25_SCREENSHOTS"):
                    folder = Path(output)
                    folder.mkdir(parents=True, exist_ok=True)
                    page.screenshot(path=folder / f"market-{label}.png", full_page=True)
            page.get_by_label("Market data source").select_option("binance_vision")
            expect(page.get_by_text("No authorized external capture in this workspace.")).to_be_visible()
