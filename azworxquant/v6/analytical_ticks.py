"""Exact, synthetic-only analytical projection of the existing XAU/USD quote model."""

from collections import Counter
from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
from importlib.metadata import PackageNotFoundError, version
from struct import Struct

from azworxquant.market_data.core import GateBlocked
from azworxquant.v6.candles import EPOCH, TIMEFRAMES, ClosedBar
from azworxquant.v6.quotes import SPEC, fixture_ns

SCALE = 1_000_000
MINUTE_US = 60_000_000
DAY_US = 24 * 60 * MINUTE_US
START_US = 1_735_689_600_000_000  # 2025-01-01T00:00:00Z
MAX_ROWS = 5_142_425
BATCH_ROWS = 1 << 17
GENERATOR = "xau-synthetic-v1"
SEED = 17017
COLUMNS = ("event_us", "source_ordinal", "bid_u", "ask_u")
PACK = Struct(">qqqq")
POLARS_VERSION = "2.2.0"
INSTRUMENT_REF = "XAU/USD.V6SIM:fixture-only:analytical-scale-6"
BACKENDS = ("reference", "polars", "duckdb")


def polars():
    try:
        if version("polars") != POLARS_VERSION or version("polars-runtime-32") != POLARS_VERSION:
            raise GateBlocked("Unexpected Polars version")
        import polars as pl
    except (PackageNotFoundError, ImportError) as exc:
        raise GateBlocked("Pinned Polars optional dependencies unavailable") from exc
    return pl


def price_units(value: Decimal):
    if not isinstance(value, Decimal) or not value.is_finite() or not 0 < value <= Decimal("999999999999"):
        raise ValueError("invalid analytical price")
    numerator, denominator = value.as_integer_ratio()
    units, remainder = divmod(numerator * SCALE, denominator)
    if remainder:
        raise ValueError("price exceeds six-decimal precision")
    return units


def project(quote):
    if (quote.event_utc.utcoffset() != timedelta(0)
            or quote.source != "synthetic-fixture" or quote.instrument_id != SPEC.instrument_id):
        raise ValueError("analytical projection requires the synthetic UTC fixture instrument")
    bid, ask = price_units(quote.bid), price_units(quote.ask)
    if ask < bid:
        raise ValueError("crossed quote")
    return fixture_ns(quote) // 1000, quote.sequence, bid, ask


def clock(us):
    return EPOCH + timedelta(microseconds=us)


def dataset_bounds(count):
    if type(count) is not int or not 1 <= count <= MAX_ROWS:
        raise ValueError("synthetic benchmark count outside supported range")
    # Split on an aligned minute. Availability never crosses this boundary.
    span_minutes = max(1, (count * 10_000 // 2) // MINUTE_US)
    return START_US, START_US + span_minutes * MINUTE_US, START_US + DAY_US


def generated_batches(count):
    """The row ordinal is capture order, with controlled in-batch timestamp swaps."""
    dataset_bounds(count)
    for base in range(0, count, BATCH_ROWS):
        stop = min(count, base + BATCH_ROWS)
        batch = []
        for i in range(base, stop):
            j = i
            if i % 4096 == 26 and i + 1 < stop:
                j += 1
            elif i % 4096 == 27 and i > base:
                j -= 1
            if j % 499 == 338:
                j -= 1  # same event timestamp and prices; ordinal retained
            tick = START_US + (j // 3 * 3) * 10_000 + (j // 600_000) * 3 * MINUTE_US
            bid = 1_900_000_000 + (j * 13 + SEED) % 8_001 + j // 50
            ask = bid + 5_000 + (j * 41 + SEED) % 20_001
            batch.append((tick, i + 1, bid, ask))
        yield batch


def logical_hash(batches):
    digest = sha256()
    for rows in batches:
        digest.update(b"".join(PACK.pack(*row) for row in rows))
    return digest.hexdigest()


def validate_batch(rows, start, end, backend, *, first_ordinal=1):
    # Python import boundary refuses floats, booleans and ragged rows before typed conversion.
    material = []
    for offset, row in enumerate(rows):
        if len(row) != 4 or any(type(x) is not int or not -(1 << 63) <= x < (1 << 63) for x in row):
            raise ValueError("expected four exact signed int64 columns")
        if row[1] != first_ordinal + offset:
            raise ValueError("source ordinal gap, duplicate or order mismatch")
        material.append(row)
    limit = 999999999999 * SCALE
    if backend == "reference":
        accepted = [row for row in material if start <= row[0] < end and 0 < row[2] <= row[3] <= limit]
        return sorted(accepted, key=lambda row: (row[0], row[1]))
    if backend != "polars":
        raise ValueError("unsupported validation backend")
    pl = polars()
    frame = pl.DataFrame(material, schema={name: pl.Int64 for name in COLUMNS}, orient="row")
    return frame.lazy().filter(
        pl.col("event_us").is_between(start, end, closed="left")
        & (pl.col("bid_u") > 0) & (pl.col("ask_u") >= pl.col("bid_u")) & (pl.col("ask_u") <= limit)
    ).sort(["event_us", "source_ordinal"]).collect(engine="streaming").rows()


@dataclass
class Quality:
    rows: int = 0
    rejected: int = 0
    source_reversals: int = 0
    equal_timestamps: int = 0
    exact_duplicates: int = 0
    missing_minutes: int = 0


def quality_for(raw_batches, canonical_batches, rejected=0):
    result = Quality(rejected=rejected)
    previous_raw = None
    for rows in raw_batches:
        for row in rows:
            stamp = row[0]
            result.source_reversals += previous_raw is not None and stamp < previous_raw
            previous_raw = stamp
    previous = None
    at_timestamp = set()
    for rows in canonical_batches:
        for stamp, ordinal, bid, ask in rows:
            result.rows += 1
            if previous is not None:
                if (stamp, ordinal) <= previous:
                    raise ValueError("non-monotonic canonical tick order")
                if stamp == previous[0]:
                    result.equal_timestamps += 1
                else:
                    at_timestamp.clear()
                    result.missing_minutes += max(0, stamp // MINUTE_US - previous[0] // MINUTE_US - 1)
            price = bid, ask
            if price in at_timestamp:
                result.exact_duplicates += 1
            at_timestamp.add(price)
            previous = stamp, ordinal
    return vars(result)


def reference_groups(rows, width):
    """Open buckets with exact OHLC. The following bucket supplies availability."""
    previous = None
    for stamp, _, bid, _ in rows:
        bucket = stamp // width
        if bucket != previous:
            if previous is not None:
                yield previous, first, open_, high, low, close, ticks
            previous = bucket
            first, open_, high, low, close, ticks = stamp, bid, bid, bid, bid, 1
        else:
            high, low, close, ticks = max(high, bid), min(low, bid), bid, ticks + 1
    if previous is not None:
        yield previous, first, open_, high, low, close, ticks


def polars_groups(frame, width):
    pl = polars()
    return frame.with_columns(bucket=pl.col("event_us") // width).group_by("bucket", maintain_order=True).agg(
        pl.col("event_us").first().alias("first"),
        pl.col("bid_u").first().alias("open"),
        pl.col("bid_u").max().alias("high"),
        pl.col("bid_u").min().alias("low"),
        pl.col("bid_u").last().alias("close"),
        pl.len().alias("ticks"),
    ).iter_rows()


def close_groups(groups, minutes):
    width = minutes * MINUTE_US
    previous = None
    for group in groups:
        if previous is not None:
            bucket, _, open_, high, low, close, ticks = previous
            yield bucket * width, (bucket + 1) * width, group[1], open_, high, low, close, ticks
        previous = group


def merged_groups(batches):
    previous = None
    for batch in batches:
        for group in batch:
            if previous is not None and previous[0] == group[0]:
                previous = (previous[0], previous[1], previous[2], max(previous[3], group[3]),
                            min(previous[4], group[4]), group[5], previous[6] + group[6])
            else:
                if previous is not None:
                    yield previous
                previous = group
    if previous is not None:
        yield previous


def spread_reference(rows):
    return Counter((ask - bid) // 1000 for _, _, bid, ask in rows)


def fixture_bars(quotes, backend):
    """Preserve the original fixture's causal and decimal presentation contract."""
    rows = [project(q) for q in quotes]
    if not rows or any(bid % 10_000 or ask % 10_000 for _, _, bid, ask in rows):
        raise ValueError("simulation fixture requires the declared two-decimal quote tick")
    if any(b[:2] <= a[:2] for a, b in zip(rows, rows[1:])):
        raise ValueError("fixture quotes must retain verified ordering")
    if backend == "polars":
        pl = polars()
        frame = pl.DataFrame(rows, schema={name: pl.Int64 for name in COLUMNS}, orient="row")
        groups = polars_groups(frame, MINUTE_US)
        bars = list(close_groups(groups, 1))
    elif backend == "duckdb":
        from azworxquant.v6.analytical_store import fixture_duckdb_bars
        bars = fixture_duckdb_bars(rows)
    else:
        raise ValueError("unsupported fixture analytical backend")
    return [
        ClosedBar(1, clock(start), clock(end), clock(available),
                  *(Decimal(v).scaleb(-6).quantize(SPEC.price_tick) for v in (open_, high, low, close)),
                  count, quotes[0].source_sha256)
        for start, end, available, open_, high, low, close, count in bars
    ]
