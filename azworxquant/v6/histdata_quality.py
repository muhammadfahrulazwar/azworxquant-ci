"""Inspect a pinned HistData archive and derive a private event-time research artifact."""
import argparse
from collections import Counter
from datetime import datetime, timedelta
from hashlib import file_digest, sha256
import json
from pathlib import Path
import re
from zipfile import ZipFile

from azworxquant.market_data.core import publish
from azworxquant.v6.quotes import EST
from azworxquant.v6.tick_import import REPO

ROW = re.compile(rb"([0-9]{8} [0-9]{9}),([0-9]{1,12}\.[0-9]{1,6}),([0-9]{1,12}\.[0-9]{1,6}),0\r?\n")
MAX_DAY_ROWS = 1_000_000
MAX_LAG_MS = 2000
MAX_LATE_PERCENT = 5
MAX_GAP_MS = 60_000


def parse(raw, ordinal):
    match = ROW.fullmatch(raw)
    if not match:
        raise ValueError("malformed HistData row")
    stamp, bid, ask = match.groups()
    h, m, s, ms = map(int, (stamp[9:11], stamp[11:13], stamp[13:15], stamp[15:18]))
    if h >= 24 or m >= 60 or s >= 60:
        raise ValueError("invalid tick time")
    def exact(price):
        whole, frac = price.split(b".")
        return int(whole) * 1_000_000 + int(frac.ljust(6, b"0"))
    bid_value, ask_value = exact(bid), exact(ask)
    if bid_value <= 0:
        raise ValueError("nonpositive quote")
    if bid_value > ask_value:
        raise ValueError("crossed quote")
    return ((h * 3600 + m * 60 + s) * 1000 + ms, ordinal, raw, bid, ask)


def ordered(rows):
    return sorted(rows, key=lambda row: (row[0], row[1]))


def displacement(rows):
    high = -1
    for tick in rows:
        yield max(0, high - tick[0])
        high = max(high, tick[0])


def inspect(archive, output, *, member, zip_digest, csv_digest, status_member=None):
    if any(path.resolve().is_relative_to(REPO) for path in (archive, output)):
        raise ValueError("keep historical bytes and reports outside the repository")
    with archive.open("rb") as file:
        actual_zip = file_digest(file, "sha256").hexdigest()
    if actual_zip != zip_digest:
        raise ValueError("archive checksum mismatch")

    counts, late_hist, precision, windows = Counter(), Counter(), Counter(), []
    day_counts, gaps = {}, []
    digest = sha256()
    previous = None
    selected = None
    min_time = max_time = None

    def process_day(day, rows, invalid, crossed):
        nonlocal previous, selected, min_time, max_time
        date = datetime.strptime(day.decode(), "%Y%m%d").replace(tzinfo=EST)
        counts.update(invalid_rows=invalid, crossed_rows=crossed)
        lags = list(displacement(rows))
        counts["adjacent_inversions"] += sum(b[0] < a[0] for a,b in zip(rows,rows[1:]))
        late_hist.update(lag for lag in lags if lag)
        sorted_rows = ordered(rows)
        seen = set()
        group_quotes = set()
        group_stamp = None
        group_count = 0
        for tick, _, raw, bid, ask in sorted_rows:
            if tick != group_stamp:
                if len(group_quotes) > 1:
                    counts["distinct_quote_timestamp_groups"] += 1
                    counts["rows_in_distinct_quote_timestamp_groups"] += group_count
                group_stamp, group_count = tick, 0
                group_quotes.clear()
                seen.clear()
            group_count += 1
            group_quotes.add((bid, ask))
            row_bytes = raw.rstrip(b"\r\n")
            counts["exact_duplicate_rows"] += row_bytes in seen
            seen.add(row_bytes)
            precision.update((len(bid.split(b".")[1]), len(ask.split(b".")[1])))
            stamp = date + timedelta(milliseconds=tick)
            if previous and (stamp - previous).total_seconds() > 60:
                gaps.append([previous.isoformat(), stamp.isoformat(), (stamp-previous).total_seconds()])
            min_time = min_time or stamp
            max_time = previous = stamp
        if len(group_quotes) > 1:
            counts["distinct_quote_timestamp_groups"] += 1
            counts["rows_in_distinct_quote_timestamp_groups"] += group_count
        day_counts[date.date().isoformat()] = len(rows)
        if date.weekday() >= 5:
            return
        start, stop = 9 * 3_600_000, 10 * 3_600_000
        session = [row for row in rows if start <= row[0] < stop]
        sorted_session = ordered(session)
        lags = list(displacement(session))
        max_gap = max((b[0]-a[0] for a,b in zip(sorted_session, sorted_session[1:])), default=0)
        late = sum(bool(value) for value in lags)
        reasons = []
        if invalid or crossed:
            reasons.append("invalid or crossed row in source day")
        if not session or sorted_session[0][0]-start > MAX_GAP_MS or stop-sorted_session[-1][0] > MAX_GAP_MS:
            reasons.append("coverage")
        if max_gap > MAX_GAP_MS:
            reasons.append("gap")
        lag = max(lags, default=0)
        if lag > MAX_LAG_MS or late * 100 > MAX_LATE_PERCENT * len(session):
            reasons.append("displacement")
        windows.append({"date": date.date().isoformat(), "rows": len(session), "late_rows": late,
                        "max_lag_ms": lag, "max_gap_ms": max_gap, "quarantine_reasons": reasons})
        if selected is None and not reasons:
            selected = (date, session, sorted_session)

    with ZipFile(archive) as zip_file:
        if zip_file.getinfo(member).file_size > 300_000_000:
            raise ValueError("CSV member exceeds inspection limit")
        expected_breaks = set()
        if status_member:
            if zip_file.getinfo(status_member).file_size > 16_384:
                raise ValueError("status member exceeds inspection limit")
            expected_breaks = set(re.findall(r"between (\d{14}) and (\d{14})",
                                            zip_file.read(status_member).decode("ascii")))
        with zip_file.open(member) as source:
            day, rows, invalid, crossed = None, [], 0, 0
            for ordinal, raw in enumerate(source, 1):
                counts["rows"] += 1
                digest.update(raw)
                key = raw[:8]
                if not key.isdigit():
                    raise ValueError("cannot attribute malformed row to source date")
                if key != day:
                    if day is not None:
                        if key < day:
                            raise ValueError("cross-day inversion exceeds normalizer policy")
                        process_day(day, rows, invalid, crossed)
                    day, rows, invalid, crossed = key, [], 0, 0
                if len(rows) + invalid + crossed >= MAX_DAY_ROWS:
                    raise ValueError("source day exceeds bounded row limit")
                try:
                    rows.append(parse(raw, ordinal))
                except ValueError as error:
                    if str(error) == "crossed quote":
                        crossed += 1
                    else:
                        invalid += 1
            if day is not None:
                process_day(day, rows, invalid, crossed)
    if digest.hexdigest() != csv_digest:
        raise ValueError("source CSV checksum mismatch")
    summary = {"schema": 1, "source_zip_sha256": zip_digest, "source_csv_sha256": csv_digest,
               "source_member": member, "source_timezone": "EST fixed UTC-05:00",
               "coverage": [str(min_time), str(max_time)], "counts": dict(counts),
               "late_rows": sum(late_hist.values()), "max_displacement_ms": max(late_hist, default=0),
               "displacement_ms_histogram": dict(sorted(late_hist.items())),
               "price_decimals_histogram": dict(precision), "valid_rows_by_date": day_counts,
               "gaps": [{"start_est": start, "end_est": end, "seconds": seconds,
                         "classification": ("vendor-reported" if tuple(
                             datetime.fromisoformat(value).strftime("%Y%m%d%H%M%S") for value in (start,end)
                         ) in expected_breaks else "unclassified")}
                        for start,end,seconds in gaps], "windows": windows,
               "policy": {"window": "first weekday 09:00–10:00 fixed EST",
                          "max_lag_ms": MAX_LAG_MS, "max_late_percent": MAX_LATE_PERCENT,
                          "max_gap_ms_and_boundary_tolerance": MAX_GAP_MS,
                          "order": "event time then original 1-based CSV row",
                          "duplicates": "preserved", "receipt_time": None},
               "approval": "pending", "engine_admission": "blocked"}
    if selected:
        date, session, normalized = selected
        artifact = b"".join(row[2] for row in normalized)
        mapping = b"".join(f"{row[1]}\n".encode() for row in normalized)
        # Compare only observable timestamp-close ambiguity. No strategy assumptions.
        originals = {row[1]: n for n,row in enumerate(session)}
        first_by_time, last_by_time = {}, {}
        longest = length = 0
        segment_end = 0
        prev_tick = -1
        for index, row in enumerate(session, 1):
            length = length + 1 if row[0] >= prev_tick else 1
            if length > longest:
                longest, segment_end = length, index
            prev_tick = row[0]
        for tick, _, _, bid, ask in normalized:
            first_by_time.setdefault(tick, (bid,ask))
            last_by_time[tick] = (bid,ask)
        overlap = {tick: (bid, ask) for tick, _, _, bid, ask
                   in session[segment_end - longest:segment_end]}
        summary["normalized"] = {
            "date_est": date.date().isoformat(), "rows": len(normalized),
            "normalized_sha256": sha256(artifact).hexdigest(), "source_ordinals_sha256": sha256(mapping).hexdigest(),
            "source_window_sha256": sha256(b"".join(row[2] for row in session)).hexdigest(),
            "moved_rows": sum(originals[row[1]] != n for n,row in enumerate(normalized)),
            "tie_first_vs_last_quote_changes": sum(first_by_time[t] != last_by_time[t] for t in first_by_time),
            "longest_nondecreasing_input_run_rows": longest,
            "overlap_timestamp_groups": len(overlap),
            "overlap_last_quote_changes": sum(last_by_time[t] != value for t, value in overlap.items()),
        }
        publish(output / "normalized.csv", artifact)
        publish(output / "source-ordinals.txt", mapping)
    publish(output / "quality.json", (json.dumps(summary, indent=2, sort_keys=True) + "\n").encode())
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--member", required=True)
    parser.add_argument("--status-member")
    parser.add_argument("--zip-sha256", required=True)
    parser.add_argument("--csv-sha256", required=True)
    args = parser.parse_args()
    inspect(args.archive, args.output, member=args.member, status_member=args.status_member,
            zip_digest=args.zip_sha256, csv_digest=args.csv_sha256)


if __name__ == "__main__":
    main()
