"""Content-addressed synthetic tick artifacts and a locked analytical sidecar."""

from collections import Counter
from contextlib import closing, contextmanager
from hashlib import sha256
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from time import perf_counter

from azworxquant.contracts import canonical_json
from azworxquant.market_data.core import StorageError, checksum, decode, publish
from azworxquant.market_data.dataset import connection, hex_id
from azworxquant.v6.analytical_ticks import (
    BATCH_ROWS, COLUMNS, GENERATOR, INSTRUMENT_REF, MINUTE_US, PACK, POLARS_VERSION, SCALE, SEED,
    TIMEFRAMES, clock, close_groups, dataset_bounds, generated_batches, logical_hash, merged_groups,
    polars, polars_groups, quality_for, reference_groups, spread_reference, validate_batch,
)
from azworxquant.v6.ledger import encode, read_completed
from azworxquant.v6.quotes import SPEC
from azworxquant.v6.tick_import import REPO

MAX_PART_BYTES = 16 * 1024 * 1024
MAX_MANIFEST_BYTES = 64 * 1024


def _local_root(path):
    root = Path(path).resolve()
    if root.is_relative_to(REPO):
        raise ValueError("analytical storage must stay outside the repository")
    return root


def _bounded_file(path, root, bound):
    if not path.resolve().is_relative_to(root) or path.is_symlink() or not path.is_file():
        raise StorageError("analytical object is not a controlled local file")
    with path.open("rb") as handle:
        data = handle.read(bound + 1)
    if not data or len(data) > bound:
        raise StorageError("empty or oversized analytical object")
    return data


def _frame(rows):
    pl = polars()
    return pl.DataFrame(rows, schema={name: pl.Int64 for name in COLUMNS}, orient="row")


def _read_frame(path):
    pl = polars()
    frame = pl.read_parquet(path, use_statistics=True, glob=False)
    if (frame.height > BATCH_ROWS or dict(frame.schema) != {name: pl.Int64 for name in COLUMNS}
            or sum(frame.null_count().row(0))):
        raise StorageError("unexpected analytical Parquet schema")
    return frame


def _object(root, object_id):
    return root / "objects" / (hex_id(object_id) + ".parquet")


def build_dataset(directory, count, *, validation="reference"):
    """Publish a bounded synthetic dataset; manifest is the final commit marker."""
    root = _local_root(directory)
    start, split, end = dataset_bounds(count)
    polars()
    parts = []
    digest = sha256()
    source_digest = sha256()
    ingestion = validation_time = writing = round_trip = 0.0
    first = last = None
    batches = iter(generated_batches(count))
    offset = 1
    with TemporaryDirectory() as temp:
        path = Path(temp) / "batch.parquet"
        while offset <= count:
            before = perf_counter()
            rows = next(batches)
            source_digest.update(b"".join(PACK.pack(*row) for row in rows))
            ingestion += perf_counter() - before
            before = perf_counter()
            canonical = validate_batch(rows, start, end, validation, first_ordinal=offset)
            reference = (canonical if validation == "reference" else
                         validate_batch(rows, start, end, "reference", first_ordinal=offset))
            if canonical != reference or len(canonical) != len(rows):
                raise StorageError("synthetic normalization parity failed")
            validation_time += perf_counter() - before
            key = canonical[0][:2]
            if last is not None and key <= last:
                raise StorageError("Parquet partitions overlap in canonical order")
            first = first or key
            last = canonical[-1][:2]
            packed = b"".join(PACK.pack(*row) for row in canonical)
            digest.update(packed)
            before = perf_counter()
            _frame(canonical).write_parquet(path, compression="zstd", row_group_size=32768)
            artifact = path.read_bytes()
            writing += perf_counter() - before
            if len(artifact) > MAX_PART_BYTES:
                raise StorageError("Parquet artifact exceeds batch size cap")
            before = perf_counter()
            if _read_frame(path).rows() != canonical:
                raise StorageError("Parquet round trip changed canonical rows")
            round_trip += perf_counter() - before
            object_id = checksum(artifact)
            publish(_object(root, object_id), artifact)
            parts.append({"sha256": object_id, "rows": len(canonical), "size_bytes": len(artifact),
                          "first_us": key[0], "last_us": last[0]})
            offset += len(rows)

    def checked_batches():
        for part in parts:
            yield _read_frame(_object(root, part["sha256"])).iter_rows()

    quality = quality_for(generated_batches(count), checked_batches())
    manifest = {
        "schema": 1, "kind": "synthetic-generated", "generator": GENERATOR, "seed": SEED,
        "instrument": SPEC.instrument_id, "instrument_spec_ref": INSTRUMENT_REF,
        "columns": list(COLUMNS), "column_type": "signed-int64-not-null", "price_scale": SCALE,
        "timezone": "UTC", "event_unit": "microseconds", "rows": count,
        "session_start_us": start, "session_end_us": end, "partition_split_us": split,
        "first_us": first[0], "last_us": last[0], "first_utc": clock(first[0]).isoformat(),
        "last_utc": clock(last[0]).isoformat(),
        "logical_sha256": digest.hexdigest(), "source_sha256": source_digest.hexdigest(),
        "parquet": {"writer": "polars", "version": POLARS_VERSION, "compression": "zstd", "parts": parts},
        "quality": quality,
    }
    content = canonical_json(manifest)
    key = checksum(content)
    publish(root / "manifests" / (key + ".json"), content)
    return key, manifest, {"ingestion_seconds": ingestion, "validation_with_reference_seconds": validation_time,
                           "parquet_write_seconds": writing, "round_trip_seconds": round_trip}


def read_manifest(directory, key):
    root = _local_root(directory)
    raw = _bounded_file(root / "manifests" / (hex_id(key) + ".json"), root, MAX_MANIFEST_BYTES)
    if checksum(raw) != key:
        raise StorageError("analytical manifest checksum mismatch")
    manifest = decode(raw)
    expected = {
        "schema": 1, "kind": "synthetic-generated", "generator": GENERATOR, "seed": SEED,
        "instrument": SPEC.instrument_id, "instrument_spec_ref": INSTRUMENT_REF,
        "columns": list(COLUMNS), "column_type": "signed-int64-not-null",
        "price_scale": SCALE, "timezone": "UTC", "event_unit": "microseconds",
    }
    if (not isinstance(manifest, dict) or canonical_json(manifest) != raw
            or any(manifest.get(k) != v for k, v in expected.items())):
        raise StorageError("unsupported analytical dataset scope or schema")
    start, split, end = dataset_bounds(manifest["rows"])
    if [start, split, end] != [manifest.get(k) for k in ("session_start_us", "partition_split_us", "session_end_us")]:
        raise StorageError("analytical partition boundary mismatch")
    parts = manifest["parquet"]["parts"]
    if (not parts or len(parts) > 40 or sum(p["rows"] for p in parts) != manifest["rows"]
            or any(not 1 <= p["rows"] <= BATCH_ROWS or not 1 <= p["size_bytes"] <= MAX_PART_BYTES
                   or not start <= p["first_us"] <= p["last_us"] < end for p in parts)
            or any(a["last_us"] > b["first_us"] for a, b in zip(parts, parts[1:]))):
        raise StorageError("invalid analytical Parquet manifest")
    hex_id(manifest["logical_sha256"])
    hex_id(manifest["source_sha256"])
    return root, manifest


@contextmanager
def snapshot(directory, key):
    root, manifest = read_manifest(directory, key)
    with TemporaryDirectory() as temp:
        paths = []
        for index, part in enumerate(manifest["parquet"]["parts"]):
            artifact = _bounded_file(_object(root, part["sha256"]), root, MAX_PART_BYTES)
            if len(artifact) != part["size_bytes"] or checksum(artifact) != part["sha256"]:
                raise StorageError("analytical Parquet object checksum mismatch")
            path = Path(temp).resolve() / f"{index:03}.parquet"
            path.write_bytes(artifact)
            paths.append(path)
        yield manifest, tuple(paths)


def verify_logical(directory, key):
    with snapshot(directory, key) as (manifest, paths):
        batches = (_read_frame(path).iter_rows() for path in paths)
        if logical_hash(batches) != manifest["logical_sha256"]:
            raise StorageError("analytical logical tick hash mismatch")
        return manifest


@contextmanager
def _restricted_db(paths=()):
    with closing(connection()) as db:
        db.execute("SET memory_limit = '512MB'")
        db.execute("SET temp_directory = ''")
        db.execute("SET allowed_paths = ?", [[str(p) for p in paths]])
        db.execute("SET enable_external_access = false")
        db.execute("SET lock_configuration = true")
        yield db


_ORDER = "struct_pack(stamp := event_us, ordinal := source_ordinal)"
_GROUP_SQL = f"""SELECT event_us // ? AS bucket, min(event_us), arg_min(bid_u, {_ORDER}),
    max(bid_u), min(bid_u), arg_max(bid_u, {_ORDER}), count(*)
    FROM ticks WHERE event_us >= ? AND event_us < ? GROUP BY bucket ORDER BY bucket"""


def fixture_duckdb_bars(rows):
    with _restricted_db() as db:
        db.execute("CREATE TABLE ticks (event_us BIGINT, source_ordinal BIGINT, bid_u BIGINT, ask_u BIGINT)")
        db.executemany("INSERT INTO ticks VALUES (?, ?, ?, ?)", rows)
        groups = db.execute(_GROUP_SQL, [MINUTE_US, rows[0][0], rows[-1][0] + 1]).fetchall()
        return list(close_groups(groups, 1))


def _bounds(manifest, partition):
    if partition == "development":
        return manifest["session_start_us"], manifest["partition_split_us"]
    if partition == "holdout":
        return manifest["partition_split_us"], manifest["session_end_us"]
    raise ValueError("explicit development or holdout partition required")


def _duck_report(db, bounds, operation):
    first, last = bounds
    counts = db.execute("""SELECT count(*), min(event_us), max(event_us), sum(ask_u-bid_u)
        FROM ticks WHERE event_us >= ? AND event_us < ?""", bounds).fetchone()
    if operation == "counts":
        return counts
    histogram = db.execute("""SELECT (ask_u-bid_u) // 1000 AS bucket, count(*) FROM ticks
        WHERE event_us >= ? AND event_us < ? GROUP BY bucket ORDER BY bucket""", bounds).fetchall()
    candles = {str(minutes): list(close_groups(db.execute(_GROUP_SQL,
                [minutes * MINUTE_US, first, last]).fetchall(), minutes)) for minutes in TIMEFRAMES}
    return {"count_time_spread": counts, "spread_buckets_1000u": histogram, "candles": candles}


def _filtered(paths, bounds, backend):
    if backend == "reference":
        for path in paths:
            yield [row for row in _read_frame(path).iter_rows() if bounds[0] <= row[0] < bounds[1]]
    elif backend == "polars":
        pl = polars()
        for path in paths:
            yield _read_frame(path).filter(pl.col("event_us").is_between(*bounds, closed="left"))
    else:
        raise ValueError("unsupported analytical backend")


def _frame_report(paths, bounds, backend, operation):
    histogram = Counter()
    candle_batches = {m: [] for m in TIMEFRAMES}
    count, first, last, spread = 0, None, None, 0
    for data in _filtered(paths, bounds, backend):
        if len(data) == 0:
            continue
        if backend == "reference":
            stamp_first, stamp_last = data[0][0], data[-1][0]
            spread += sum(row[3] - row[2] for row in data)
            if operation == "summary":
                histogram.update(spread_reference(data))
                for m in TIMEFRAMES:
                    candle_batches[m].append(list(reference_groups(data, m * MINUTE_US)))
        else:
            pl = polars()
            stamp_first, stamp_last = data["event_us"][0], data["event_us"][-1]
            spreads = data.select(spread=pl.col("ask_u") - pl.col("bid_u"))
            spread += spreads["spread"].cast(pl.Int128).sum()
            if operation == "summary":
                histogram.update(dict(spreads.with_columns(bucket=pl.col("spread") // 1000)
                                      .group_by("bucket").len().iter_rows()))
                for m in TIMEFRAMES:
                    candle_batches[m].append(list(polars_groups(data, m * MINUTE_US)))
        count += len(data)
        first = stamp_first if first is None else first
        last = stamp_last
    counts = (count, first, last, spread if count else None)
    if operation == "counts":
        return counts
    candles = {str(m): list(close_groups(merged_groups(candle_batches[m]), m)) for m in TIMEFRAMES}
    return {"count_time_spread": counts,
            "spread_buckets_1000u": sorted(histogram.items()), "candles": candles}


@contextmanager
def research_queries(directory, key, backend):
    """Yield a partition-only query function backed by a private verified snapshot."""
    def operation_checked(operation):
        if operation not in ("summary", "counts"):
            raise ValueError("unsupported analytical operation")
        return operation

    with snapshot(directory, key) as (manifest, paths):
        if backend == "duckdb":
            with _restricted_db(paths) as db:
                # Parameterized native relation binding; no client SQL inputs.
                db.read_parquet([str(p) for p in paths]).create_view("ticks")
                yield manifest, lambda partition, operation="summary": _duck_report(
                    db, _bounds(manifest, partition), operation_checked(operation))
        else:
            yield manifest, lambda partition, operation="summary": _frame_report(
                paths, _bounds(manifest, partition), backend, operation_checked(operation))


def evidence_summary(ledger_path, run_id, *, forecast_journal=None, forecast_id=None):
    """Read sealed synthetic development evidence, returning numbers only."""
    with closing(sqlite3.connect(_local_root(ledger_path).as_uri() + "?mode=ro", uri=True)) as db:
        manifest, evidence = read_completed(db, run_id)
    if (manifest.get("partition") != "development" or manifest.get("configuration", {}).get("synthetic") is not True
            or evidence.get("replay", {}).get("synthetic") is not True):
        raise ValueError("analytical evidence requires synthetic development")
    result = {"closed_bars": len(evidence["bars"]), "structure_events": len(evidence["structure"])}
    if forecast_journal is not None:
        from azworxquant.v6.forecast_lab import council_forecast_evidence, read_benchmark
        with closing(sqlite3.connect(_local_root(forecast_journal).as_uri() + "?mode=ro", uri=True)) as db:
            report = read_benchmark(db, forecast_id)
        if report is None:
            raise ValueError("forecast evidence not found")
        result.update(council_forecast_evidence(report))
    return result


def forecast_baseline(directory, dataset_key, journal, backend, *, window=6, horizon=2):
    """Hand only closed development M1 bars to the existing offline prediction journal."""
    from decimal import Decimal
    from azworxquant.v6.prediction import evaluate

    journal = _local_root(journal)
    if journal.is_relative_to(_local_root(directory)):
        raise ValueError("prediction journal must be separate from immutable analytical storage")
    with research_queries(directory, dataset_key, backend) as (_, query):
        bars = [
            {"start": clock(start).isoformat(), "available_at": clock(available).isoformat(),
             "close": str(Decimal(close).scaleb(-6))}
            for start, _, available, _, _, _, close, _ in query("development")["candles"]["1"]
        ]
    run_id = checksum(encode(["mission17-development-baseline", dataset_key]).encode())
    with closing(sqlite3.connect(journal)) as db:
        count = evaluate(bars, db, run_id, None, window=window, horizon=horizon, synthetic=True)
    return {"run_id": run_id, "partition": "development", "forecasts": count, "dataset": dataset_key}
