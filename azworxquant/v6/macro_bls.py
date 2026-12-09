"""Bounded BLS CPI acquisition and sealed point-in-time capture readback."""

from contextlib import closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from html.parser import HTMLParser
from pathlib import Path
import re
import sqlite3
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener

from azworxquant.market_data.core import checksum
from azworxquant.v6.ai_gateway import strict_json
from azworxquant.v6 import bls_vintage
from azworxquant.v6.ledger import encode
from azworxquant.v6.macro import Release, number, utc
from azworxquant.v6.macro_providers import BLS_ENDPOINT, BLS_RIGHTS, BLS_SERIES, ProviderProfile

CALENDAR = "https://www.bls.gov/schedule/news_release/cpi.htm"
CATALOG = "https://data.bls.gov/timeseries/" + BLS_SERIES
UNIT = "index 1982–84=100 (seasonally adjusted)"
TITLE = "CPI-U All Items, U.S. city average"
MAX_CAPTURE = 256 * 1024
MAX_DATABASE = 16 * 1024 * 1024
PROVIDER = ProviderProfile("bls-public", "bls-public", ("CPIAUCSL",), BLS_ENDPOINT, "none", None,
                           request_budget=2, rights_reference=BLS_RIGHTS, retain=True)


class AcquisitionError(ValueError):
    pass


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def fetch(url):
    formats = {BLS_ENDPOINT: "application/json", CALENDAR: "text/html",
               bls_vintage.URL: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"}
    if url not in formats:
        raise AcquisitionError("unapproved_source")
    request = Request(url, headers={"User-Agent": "AzworxQuant research (bounded public macro acquisition)",
                                    "Accept": formats[url]})
    limit = bls_vintage.MAX_BYTES if url == bls_vintage.URL else MAX_CAPTURE
    try:
        with build_opener(NoRedirect()).open(request, timeout=10) as response:
            expected = formats[url]
            if response.status != 200 or response.headers.get_content_type() != expected:
                raise AcquisitionError("unexpected_response")
            body = response.read(limit + 1)
    except HTTPError as exc:
        code = exc.code
        exc.close()
        raise AcquisitionError("rate_limited" if code == 429 else f"http_{code}") from None
    except URLError as exc:
        raise AcquisitionError("timeout" if isinstance(exc.reason, TimeoutError) else "source_unreachable") from None
    except TimeoutError:
        raise AcquisitionError("timeout") from None
    if len(body) > limit:
        raise AcquisitionError("response_too_large")
    return body


def observations(raw, acquired):
    body = strict_json(raw)
    if not isinstance(body, dict) or body.get("status") != "REQUEST_SUCCEEDED":
        message = str(body.get("message", ())).casefold() if isinstance(body, dict) else ""
        raise AcquisitionError("rate_limited" if any(word in message for word in ("threshold", "limit"))
                               else "invalid_bls_response")
    series, = body["Results"]["series"]
    rows = series["data"]
    if series["seriesID"] != BLS_SERIES or not isinstance(rows, list) or len(rows) > 60:
        raise AcquisitionError("unexpected_series_or_row_count")
    digest = checksum(raw)
    seen = set()
    output = []
    for row in rows:
        month, year, value = row["period"], row["year"], row["value"]
        if not re.fullmatch(r"M(?:0[1-9]|1[0-2])", month) or not re.fullmatch(r"\d{4}", year):
            raise AcquisitionError("invalid_month")
        period = f"{year}-{month[1:]}-01"
        if period in seen or period > acquired.date().isoformat():
            raise AcquisitionError("duplicate_or_future_period")
        seen.add(period)
        if value not in ("-", ".") and number(value) <= 0:
            raise AcquisitionError("invalid_cpi_value")
        missing = value in ("-", ".")
        output.append((Release(provider=PROVIDER.id, indicator="CPIAUCSL", period=period,
                               vintage=lab_capture_id(acquired, digest)[:40],
                               status="unavailable" if missing else "published", acquired=acquired,
                               actual=None if missing else value, kind="observed", source=BLS_ENDPOINT),
                       digest))
    return output


class CalendarRows(HTMLParser):
    def __init__(self):
        super().__init__()
        self.inside = False
        self.row = None
        self.cell = None
        self.rows = []

    def handle_starttag(self, tag, attrs):
        if tag == "table" and "release-list" in dict(attrs).get("class", "").split():
            self.inside = True
        if self.inside and tag == "tr":
            self.row = []
        if self.row is not None and tag == "td":
            self.cell = ""

    def handle_data(self, data):
        if self.cell is not None:
            self.cell += data

    def handle_endtag(self, tag):
        if self.cell is not None and tag == "td":
            self.row.append(" ".join(self.cell.split()))
            self.cell = None
        if self.row is not None and tag == "tr":
            if self.row:
                self.rows.append(self.row)
            self.row = None
        if self.inside and tag == "table":
            self.inside = False


def calendar_entries(raw):
    from zoneinfo import ZoneInfo

    parser = CalendarRows()
    parser.feed(raw.decode())
    if not 1 <= len(parser.rows) <= 48:
        raise AcquisitionError("invalid_calendar")
    # Eastern Time is stated on the BLS schedule. Keep its DST rules separate from display zones.
    eastern = ZoneInfo("America/New_York")
    result = []
    for period, day, time in parser.rows:
        if time in ("", "TBD"):
            continue
        ref = datetime.strptime(period, "%B %Y").date().isoformat()
        parts = day.split(maxsplit=1)
        day = parts[0].rstrip(".")[:3] + " " + parts[1]
        scheduled = datetime.strptime(f"{day} {time}", "%b %d, %Y %I:%M %p").replace(tzinfo=eastern)
        result.append({"period": ref, "scheduled": utc(scheduled).isoformat(), "source": CALENDAR,
                       "source_sha256": checksum(raw)})
    return result


def lab_capture_id(acquired, digest):
    return checksum(encode([acquired.isoformat(timespec="microseconds"), digest]).encode())


def capture(path, *, next_fetch=fetch, clock=lambda: datetime.now(timezone.utc)):
    """One operator invocation, two GETs at most, with no retries."""
    raw = next_fetch(BLS_ENDPOINT)
    acquired = utc(clock())
    rows = observations(raw, acquired)
    calendar_raw, calendar_time = None, None
    calendar_status = "available"
    try:
        calendar_raw = next_fetch(CALENDAR)
        calendar_time = utc(clock())
        calendar_entries(calendar_raw)
    except (AcquisitionError, ValueError, TypeError, LookupError):
        calendar_raw, calendar_time = None, None
        calendar_status = "unavailable"
    save_capture(path, BLS_ENDPOINT, acquired, raw)
    if calendar_raw is not None:
        save_capture(path, CALENDAR, calendar_time, calendar_raw)
    return {"observations": len(rows), "acquired": acquired.isoformat(), "source_sha256": checksum(raw),
            "calendar_status": calendar_status}


def capture_revision(path, *, next_fetch=fetch, clock=lambda: datetime.now(timezone.utc)):
    raw = next_fetch(bls_vintage.URL)
    acquired = utc(clock())
    values = bls_vintage.revised_values(raw)
    save_capture(path, bls_vintage.URL, acquired, raw)
    return {"rows": len(values), "acquired": acquired.isoformat(), "sha256": checksum(raw)}


def save_capture(path, source, acquired, raw):
    if (path.is_symlink() or any(path.with_name(path.name + s).is_symlink() for s in ("-journal", "-wal", "-shm"))
            or (path.exists() and path.stat().st_size >= MAX_DATABASE)
            or source not in (BLS_ENDPOINT, CALENDAR, bls_vintage.URL)
            or len(raw) > (bls_vintage.MAX_BYTES if source == bls_vintage.URL else MAX_CAPTURE)):
        raise AcquisitionError("invalid_capture_storage")
    acquired = utc(acquired).isoformat(timespec="microseconds")
    digest = checksum(raw)
    identity = checksum(encode([source, acquired, digest]).encode())
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("""CREATE TABLE IF NOT EXISTS bls_capture_v1 (
            id TEXT PRIMARY KEY, source TEXT NOT NULL, acquired TEXT NOT NULL, digest TEXT NOT NULL, raw BLOB NOT NULL)""")
        db.execute("INSERT OR IGNORE INTO bls_capture_v1 VALUES (?,?,?,?,?)", (identity, source, acquired, digest, raw))


def public_snapshot(path: Path | None, as_of):
    """Descriptive snapshots are available only from their observed acquisition time."""
    as_of = utc(as_of)
    seen, history, calendar = {}, [], []
    revision = None
    if path is not None and (path.exists() or path.is_symlink()):
        from azworxquant.v6.terminal_jobs import safe_file

        path = safe_file(path.parent, path.name, limit=MAX_DATABASE)
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            db.execute("PRAGMA trusted_schema=OFF")
            captures = db.execute("SELECT * FROM bls_capture_v1 ORDER BY acquired, id").fetchall()
        for identity, source, acquired, digest, raw in captures:
            if digest != checksum(raw) or identity != checksum(encode([source, acquired, digest]).encode()):
                raise ValueError("BLS capture integrity mismatch")
            at = utc(acquired)
            if at > as_of:
                continue
            if source == bls_vintage.URL:
                if revision is None:
                    revision = (at, bls_vintage.revised_values(raw))
                continue
            if source == CALENDAR:
                calendar = [{**entry, "acquired": at.isoformat()} for entry in calendar_entries(raw)]
                continue
            if source != BLS_ENDPOINT:
                raise ValueError("unknown capture origin")
            for row, digest in observations(raw, at):
                prior = seen.get(row.period)
                if prior and prior["actual"] == row.actual:
                    # A refresh confirms freshness without changing the vintage of the reading.
                    prior["last_checked"] = at.isoformat()
                    continue
                data = {**row.payload(), "series": BLS_SERIES, "unit": UNIT, "source_sha256": digest,
                        "status": "unavailable" if row.actual is None else "revised" if prior and prior["actual"] is not None else "published",
                        "previous_vintage_value": prior["actual"] if prior else None,
                        "last_checked": at.isoformat(), "historical_eligible": False}
                seen[row.period] = data
                history.append(data)
    if revision:
        from azworxquant.v6.economic_events import match_vintage

        archive_time, revised = revision
        for row in history:
            value = revised.get(row["period"])
            if value is not None and row["actual"] is not None and number(value) == number(row["actual"]):
                archived = {"series": BLS_SERIES, "period": row["period"], "unit": UNIT, "value": value,
                            "vintage": "annual-seasonal-revision-2026", "acquired": archive_time.isoformat()}
                match = match_vintage({**row, "value": row["actual"]}, archived, as_of)
                row["revision_match"] = {**match, "value": value, "publication_date": bls_vintage.REVISION_DATE,
                                         "source": bls_vintage.URL, "source_sha256": bls_vintage.SOURCE_SHA256}
    scheduled = {entry["period"]: entry for entry in calendar}
    latest = sorted((r for r in seen.values() if r["actual"] is not None), key=lambda r: r["period"], reverse=True)
    current = latest[0] if latest else None
    if current and current["period"] in scheduled:
        current = {**current, "scheduled": scheduled[current["period"]]["scheduled"],
                   "schedule_evidence": scheduled[current["period"]]}
    previous = None
    if current:
        month = datetime.fromisoformat(current["period"])
        prev_month = (month - timedelta(days=1)).replace(day=1).date().isoformat()
        previous = seen.get(prev_month)
        if previous and previous["actual"] is None:
            previous = None
    upcoming = min((r for r in calendar if utc(r["scheduled"]) > as_of), key=lambda r: r["scheduled"], default=None)
    return {
        "series": BLS_SERIES, "title": TITLE, "unit": UNIT, "source": BLS_ENDPOINT, "catalog": CATALOG,
        "rights": BLS_RIGHTS, "as_of": as_of.isoformat(), "latest": current, "previous": previous,
        "change": str(Decimal(current["actual"]) - Decimal(previous["actual"])) if previous else None,
        "next_scheduled": upcoming, "schedule": calendar, "history": history, "historical_eligible": 0,
        "freshness": ("unavailable" if not current else "stale" if
                      as_of.date().toordinal() - datetime.fromisoformat(current["period"]).date().toordinal() > 75
                      else "recent-reference-period"),
        "publication_status": "exact_release_vintage_unverified",
    }


def analyst_context(view, *, descriptive=False):
    result = {"mode": "deterministic", "series": view["series"], "cutoff": view["as_of"],
              "historical_eligible": view["historical_eligible"],
              "status": "unavailable", "reason": view["publication_status"]}
    if descriptive and (latest := view["latest"]):
        result.update(status="descriptive-only", actual=latest["actual"], unit=latest["unit"],
                      known_since=latest["acquired"], source_sha256=latest["source_sha256"])
    return result
