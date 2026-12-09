"""Causal macro event projections and synthetic-only quote-window measurements."""
from datetime import timedelta
from statistics import pstdev

from azworxquant.v6 import research_evidence as aligned, strategy_lab
from azworxquant.v6.macro import number, utc
from azworxquant.v6.macro_bls import BLS_SERIES, UNIT

WINDOWS = (-5, 0, 5, 15, 30, 60)
STATES = ("scheduled", "published", "revised", "delayed", "cancelled", "unavailable")


def match_vintage(observation, archived, cutoff):
    """Compare normalized evidence; acquisition never inherits the embargo time."""
    for key in ("series", "period", "unit"):
        if observation[key] != archived[key]:
            raise ValueError("release vintage does not match the observation")
    if observation["series"] != BLS_SERIES or observation["unit"] != UNIT:
        raise ValueError("unsupported exact vintage series")
    if number(observation["value"]) != number(archived["value"]):
        raise ValueError("release vintage does not match the observation")
    published = utc(archived["published"]) if archived.get("published") else None
    acquired = utc(observation["acquired"])
    archive_acquired = utc(archived["acquired"])
    if published is not None and published > min(acquired, archive_acquired):
        raise ValueError("archive publication follows acquisition")
    known = max(acquired, archive_acquired)
    return {"vintage": archived["vintage"], "documented_publication": published.isoformat() if published is not None else None,
            "first_verifiable_at": known.isoformat(), "available": known <= utc(cutoff),
            "historical_eligible": False,
            "reason": "archive_match_does_not_prove_original_availability"}


def calendar_state(*, scheduled=None, published=None, revised=False, cancelled=False, cutoff):
    cutoff = utc(cutoff)
    if cancelled:
        return "cancelled"
    if published and utc(published) <= cutoff:
        if revised:
            return "revised"
        return "delayed" if scheduled and utc(scheduled) < utc(published) else "published"
    return "scheduled" if scheduled and utc(scheduled) > cutoff else "unavailable"


def calendar(view):
    as_of = view["as_of"]
    rows = []
    history = sorted(view["history"], key=lambda r: (r["acquired"], r["period"]))
    earlier = {}
    for raw in history:
        key = raw["period"]
        previous = (utc(key + "T00:00:00+00:00").date() - timedelta(days=1)).replace(day=1).isoformat()
        rows.append({"state": "revised" if raw["status"] == "revised" or raw.get("revision_match") else "unavailable",
                     "type": "observed", "period": key, "actual": raw["actual"],
                     "previous": earlier.get(previous), "previous_vintage": raw["previous_vintage_value"],
                     "revision_match": raw.get("revision_match"),
                     "at": raw["acquired"], "source": raw["source"], "sha256": raw["source_sha256"],
                     "historical_eligible": False, "surprise": None})
        earlier[key] = raw["actual"]
    for row in view["schedule"]:
        rows.append({"state": calendar_state(scheduled=row["scheduled"], cutoff=as_of), "type": "schedule",
                     "period": row["period"], "at": row["scheduled"], "actual": None,
                     "previous": earlier.get(view["latest"]["period"]) if view["latest"] and utc(row["scheduled"]) > utc(as_of) else None,
                     "source": row["source"], "sha256": row["source_sha256"],
                     "historical_eligible": False, "surprise": None})
    return sorted(rows, key=lambda row: (row["at"], row["period"]), reverse=True)


def analyze_synthetic(session, event, cutoff, windows=WINDOWS):
    """Use closed one-minute quote samples. An incomplete segment has no price metrics."""
    if (not windows or len(windows) != len(set(windows)) or any(w not in WINDOWS for w in windows)
            or any(type(w) is not int for w in windows)):
        raise ValueError("invalid event windows")
    _, approved = strategy_lab.fixture()
    if session != approved[0]:
        raise ValueError("only the pinned development fixture is supported")
    event, cutoff = utc(event), utc(cutoff)
    rows = []
    for q in session.ticks:
        at = q.event_utc
        if at > cutoff:
            break
        if not at.second and not at.microsecond:
            rows.append((at, (q.ask + q.bid) / 2, q.ask - q.bid))
    by_time = {row[0]: row[1:] for row in rows}
    result = []
    for offset in windows:
        end = event + timedelta(minutes=offset)
        left, right = (end, event) if offset < 0 else (event, end)
        expected = 1 + int((right - left).total_seconds()) // 60
        segment = [by_time[t] for m in range(expected) if (t := left + timedelta(minutes=m)) in by_time]
        item = {"minutes": offset, "start": left.isoformat(), "end": right.isoformat(),
                "samples": len(segment), "expected": expected,
                "coverage": len(segment) / expected,
                "status": "available" if len(segment) == expected and right <= cutoff else
                          "pending_at_cutoff" if right > cutoff else "missing_quotes"}
        if item["status"] == "available":
            first, first_spread = segment[0]
            last, last_spread = segment[-1]
            changes = [right[0] / left[0] - 1 for left, right in zip(segment, segment[1:])]
            item.update(return_pct=str((last / first - 1) * 100),
                        volatility_pct=str(pstdev(changes) * 100) if changes else None,
                        favorable_usd=str(max(row[0] - first for row in segment)),
                        adverse_usd=str(min(row[0] - first for row in segment)),
                        spread_change_usd=str(last_spread - first_spread))
        result.append(item)
    return {"kind": "synthetic", "event": event.isoformat(), "cutoff": cutoff.isoformat(),
            "market_sha256": session.descriptor()["sha256"], "windows": result}


def synthetic_evidence(session, macro, cutoff, windows=WINDOWS):
    # The pinned DGS2 initial release has a verified synthetic publication and acquisition.
    release = next((row for row in macro["history"] if row["indicator"] == "DGS2"
                    and row["vintage"] == "initial" and row["kind"] == "synthetic"
                    and row["availability"] and utc(row["availability"]) <= utc(cutoff)), None)
    if not release:
        return {"kind": "synthetic", "status": "unavailable", "windows": []}
    result = analyze_synthetic(session, release["published"], cutoff, windows)
    observed = tuple(r["vintage"] for r in macro["history"] if r["release_id"] == release["release_id"]
                     and r["availability"] and utc(r["availability"]) <= utc(cutoff))
    return {**result, "status": "available", "indicator": release["indicator"], "actual": release["actual"],
            "vintages": observed, "available_at": release["availability"],
            "classification": calendar_state(scheduled=release["scheduled"], published=release["published"], cutoff=cutoff),
            "minutes_since_release": (utc(cutoff) - utc(release["published"])).total_seconds() / 60,
            "surprise": None, "macro_sha256": aligned.FINGERPRINT}
