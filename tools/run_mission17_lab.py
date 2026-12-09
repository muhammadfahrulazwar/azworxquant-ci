"""Generate, measure, verify and visualize synthetic data without external services."""

import argparse
import json
import os
from pathlib import Path
import platform
from statistics import median
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter, process_time

from azworxquant.market_data.core import checksum, publish
from azworxquant.v6.analytical_store import (
    build_dataset, evidence_summary, forecast_baseline, research_queries, verify_logical,
)
from azworxquant.v6.analytical_ticks import (
    BACKENDS, GENERATOR, SEED, dataset_bounds, generated_batches, validate_batch,
)
from azworxquant.v6.ledger import encode
from azworxquant.v6.learning import _validate_external_path

SIZES = (10_000, 100_000, 1_000_000, 5_142_425)
PARTITIONS = ("development", "holdout")
DEP_REVIEW = "synthetic-only reviewed optional dependencies"


def distribution(samples):
    return {"median": median(samples), "min": min(samples), "max": max(samples), "samples": samples}


def peak_rss():
    try:
        import resource
    except ImportError:
        return None
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return rss if sys.platform == "darwin" else rss * 1024


def _measure(directory, key, backend, repeats):
    started, cpu = perf_counter(), process_time()
    query_times, aggregation_times, validation_times, ingestion_times = [], [], [], []
    cold = perf_counter()
    fingerprints = {}
    with research_queries(directory, key, backend) as (manifest, query):
        for trial in range(repeats + 1):
            begin = perf_counter()
            counts = {p: query(p, "counts") for p in PARTITIONS}
            query_seconds = perf_counter() - begin
            begin = perf_counter()
            results = {p: query(p) for p in PARTITIONS}
            aggregate = perf_counter() - begin
            if any(results[p]["count_time_spread"] != counts[p] for p in PARTITIONS):
                raise ValueError("analytical counts disagree")
            current = {p: checksum(encode(value).encode()) for p, value in results.items()}
            if trial == 0:
                cold = perf_counter() - cold
                fingerprints = current
            else:
                if current != fingerprints:
                    raise ValueError("non-deterministic analytical query")
                query_times.append(query_seconds)
                aggregation_times.append(aggregate)
        if backend in ("reference", "polars"):
            start, _, end = dataset_bounds(manifest["rows"])
            for _ in range(repeats):
                validation = ingestion = 0.0
                offset = 1
                batches = iter(generated_batches(manifest["rows"]))
                while offset <= manifest["rows"]:
                    begin = perf_counter()
                    rows = next(batches)
                    ingestion += perf_counter() - begin
                    begin = perf_counter()
                    count = len(validate_batch(rows, start, end, backend, first_ordinal=offset))
                    validation += perf_counter() - begin
                    if count != len(rows):
                        raise ValueError("unexpected validation rejection")
                    offset += len(rows)
                validation_times.append(validation)
                ingestion_times.append(ingestion)
    timing = distribution(aggregation_times)
    return {
        "backend": backend, "cold_seconds": cold, "aggregation_seconds": timing,
        "query_seconds": distribution(query_times),
        "validation_seconds": distribution(validation_times) if validation_times else None,
        "ingestion_seconds": distribution(ingestion_times) if ingestion_times else None,
        "rows_per_second": manifest["rows"] / timing["median"],
        "peak_rss_bytes": peak_rss(), "cpu_seconds": process_time() - cpu,
        "worker_wall_seconds": perf_counter() - started, "partition_result_sha256": fingerprints,
        "partition_counts": {p: counts[p][0] for p in PARTITIONS},
    }


def _worker(*args):
    env = dict(os.environ, POLARS_MAX_THREADS="2")
    proc = subprocess.run([sys.executable, "-m", "tools.run_mission17_lab", "_worker", *map(str, args)],
                          env=env, check=True, capture_output=True, text=True)
    return json.loads(proc.stdout)


def run_benchmarks(output, sizes, repeats=3):
    from importlib.metadata import version

    root = _validate_external_path(Path(output))
    measurements = []
    for count in sizes:
        print(f"Benchmarking {count:,} synthetic ticks", file=sys.stderr, flush=True)
        key, manifest, build_timing = _worker("build", root, count)
        metrics = [_worker("measure", root, key, backend, repeats) for backend in BACKENDS]
        parity = all(m["partition_result_sha256"] == metrics[0]["partition_result_sha256"] for m in metrics)
        if not parity:
            raise ValueError("analytical parity failed")
        parquet_bytes = sum(p["size_bytes"] for p in manifest["parquet"]["parts"])
        measurements.append({
            "rows": count, "manifest_sha256": key, "source_sha256": manifest["source_sha256"],
            "logical_sha256": manifest["logical_sha256"], "first_utc": manifest["first_utc"],
            "last_utc": manifest["last_utc"], "quality": manifest["quality"],
            "parity": parity, "parquet_bytes": parquet_bytes, "fixed_width_bytes": count * 32,
            "compression_ratio": count * 32 / parquet_bytes, "build": build_timing, "backends": metrics,
        })
    result = {
        "schema": 1, "generator": GENERATOR, "seed": SEED, "synthetic": True, "warm_repeats": repeats,
        "hardware": {"platform": platform.platform(), "machine": platform.machine(),
                     "logical_cpus_visible": os.cpu_count(), "python": platform.python_version()},
        "versions": {name: version(name) for name in ("polars", "polars-runtime-32", "duckdb")},
        "dependency_review": DEP_REVIEW, "measurements": measurements,
    }
    data = encode(result).encode()
    identifier = checksum(data)
    publish(root / ("benchmark-" + identifier + ".json"), data)
    return identifier, result


def read_benchmark(path):
    path = Path(path).resolve()
    with path.open("rb") as handle:
        raw = handle.read(256 * 1024 + 1)
    if len(raw) > 256 * 1024 or path.name != "benchmark-" + checksum(raw) + ".json":
        raise ValueError("benchmark evidence checksum mismatch")
    report = json.loads(raw)
    if report.get("schema") != 1 or report.get("generator") != GENERATOR or report.get("synthetic") is not True:
        raise ValueError("expected a synthetic benchmark report")
    return report


def dashboard(report_path, output, bundle, license_path):
    from azworxquant.v6.admission import PUBLICATION_AGE_UTC
    from azworxquant.v6.dashboard import render
    from azworxquant.v6.runtime import build_fixture_ledger

    out = _validate_external_path(output, report_path)
    with TemporaryDirectory() as tmp:
        ledger = Path(tmp) / "data-engine-demo.sqlite"
        run = build_fixture_ledger(ledger, engine_mode="stdlib-reference")["runs"]["S1:window-a:dev"]
        gates = [
            {"gate": "human-owner-approval", "status": "CLOSED", "detail": "Mission 17 synthetic only"},
            {"gate": "native-rc10-publication-age", "status": "CLOSED",
             "detail": PUBLICATION_AGE_UTC.isoformat()},
            {"gate": "native-rc10-admission-evidence", "status": "CLOSED", "detail": "No admission pin"},
        ]
        artifact = render(ledger, run, bundle.read_bytes(), license_path.read_bytes(),
                          data_engine_lab=read_benchmark(report_path), admission_gates=gates)
    out.write_bytes(artifact)


def main():
    if len(sys.argv) > 2 and sys.argv[1] == "_worker":
        mode, directory, *args = sys.argv[2:]
        if mode == "build":
            result = build_dataset(directory, int(args[0]), validation="polars")
        elif mode == "measure":
            result = _measure(directory, args[0], args[1], int(args[2]))
        else:
            raise ValueError("unknown benchmark worker mode")
        print(json.dumps(result))
        return
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    bench = sub.add_parser("benchmark")
    bench.add_argument("directory", type=Path)
    bench.add_argument("--sizes", nargs="+", type=int, default=SIZES, choices=SIZES)
    bench.add_argument("--repeats", type=int, default=3, choices=range(2, 6))
    query = sub.add_parser("query")
    query.add_argument("directory", type=Path)
    query.add_argument("manifest")
    query.add_argument("--backend", choices=BACKENDS, default="reference")
    query.add_argument("--partition", choices=PARTITIONS, required=True)
    query.add_argument("--counts-only", action="store_true")
    verify = sub.add_parser("verify")
    verify.add_argument("directory", type=Path)
    verify.add_argument("manifest")
    forecast = sub.add_parser("forecast-baseline")
    forecast.add_argument("directory", type=Path)
    forecast.add_argument("manifest")
    forecast.add_argument("journal", type=Path)
    forecast.add_argument("--backend", choices=BACKENDS, default="reference")
    evidence = sub.add_parser("evidence")
    evidence.add_argument("ledger", type=Path)
    evidence.add_argument("run_id")
    evidence.add_argument("--forecast-journal", type=Path)
    evidence.add_argument("--forecast-id")
    html = sub.add_parser("dashboard")
    html.add_argument("report", type=Path)
    html.add_argument("output", type=Path)
    html.add_argument("--bundle", type=Path, required=True)
    html.add_argument("--license", type=Path, required=True)
    args = parser.parse_args()
    if args.action == "benchmark":
        key, _ = run_benchmarks(args.directory, tuple(dict.fromkeys(args.sizes)), args.repeats)
        print(args.directory / f"benchmark-{key}.json")
    elif args.action == "query":
        with research_queries(args.directory, args.manifest, args.backend) as (_, read):
            print(encode(read(args.partition, "counts" if args.counts_only else "summary")))
    elif args.action == "verify":
        print(encode(verify_logical(args.directory, args.manifest)))
    elif args.action == "forecast-baseline":
        print(encode(forecast_baseline(args.directory, args.manifest, args.journal, args.backend)))
    elif args.action == "evidence":
        if bool(args.forecast_journal) != bool(args.forecast_id):
            parser.error("forecast journal and ID must be provided together")
        print(encode(evidence_summary(args.ledger, args.run_id,
                                      forecast_journal=args.forecast_journal, forecast_id=args.forecast_id)))
    else:
        dashboard(args.report, args.output, args.bundle, args.license)


if __name__ == "__main__":
    main()
