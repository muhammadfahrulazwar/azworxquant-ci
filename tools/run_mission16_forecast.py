"""List, benchmark, and read the Mission 16 forecasting lab."""

import argparse
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import sys
from time import perf_counter

from azworxquant.v6.ai_gateway import load_registry
from azworxquant.v6.forecast_data import SCENARIOS, validate_values
from azworxquant.v6.forecast_lab import Candidate, digest, read_benchmark, run_benchmark
from azworxquant.v6.learning import _validate_external_path
from azworxquant.v6.prediction import MODEL, REVISION, chronos
from azworxquant.v6.runtime import build_fixture_ledger


def block_network(event, _args):
    if event in {"socket.connect", "socket.getaddrinfo", "socket.sendto"}:
        raise RuntimeError("network forbidden during local benchmark")


def local_chronos(directory, memory_mib, cpu_seconds):
    import resource

    resource.setrlimit(resource.RLIMIT_AS, (memory_mib * 1024**2, memory_mib * 1024**2))
    resource.setrlimit(resource.RLIMIT_CPU, (cpu_seconds, cpu_seconds + 1))
    start = perf_counter()
    try:
        predictor = chronos(directory)
    except (ImportError, ValueError, RuntimeError, OSError, MemoryError):
        return Candidate("amazon", MODEL, "local", None, REVISION, "median",
                         unavailable="verified artifacts, CPU dependencies or memory unavailable")

    def predict(request):
        points, quantiles = predictor.quantile_forecast(
            [row.close for row in request.window], request.horizon, request.quantiles,
        )
        return validate_values(request, points, zip(request.quantiles, quantiles), REVISION), {
            "runtime": predictor.runtime,
        }

    return Candidate("amazon", MODEL, "local", predict, REVISION, "median", (0.1, 0.9),
                     cold_start_ms=(perf_counter() - start) * 1000, binding=digest(predictor.runtime))


def mock_candidate(statistic):
    def predict(request):
        last, previous = request.window[-1].close, request.window[-2].close
        points = [last + (last - previous) * step for step in range(1, request.horizon + 1)]
        return validate_values(request, points, (
            (0.1, [p - 0.3 for p in points]), (0.9, [p + 0.3 for p in points]),
        ), "v1"), {}

    return Candidate("fixture", "mock-linear", "mock", predict, "v1", statistic, (0.1, 0.9))


def dashboard(journal, run_id, output, bundle, license_path):
    from tempfile import TemporaryDirectory
    from azworxquant.v6.dashboard import render

    with TemporaryDirectory() as tmp:
        ledger = Path(tmp) / "dashboard.sqlite"
        seeded = build_fixture_ledger(ledger, engine_mode="stdlib-reference")
        html = render(ledger, seeded["runs"]["S1:window-a:dev"],
                      bundle.read_bytes(), license_path.read_bytes(), forecast_lab=(journal, run_id))
    output.write_bytes(html)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="operation", required=True)
    validate = sub.add_parser("validate")
    validate.add_argument("config", type=Path)
    run = sub.add_parser("run")
    run.add_argument("journal", type=Path)
    run.add_argument("--models", nargs="+", choices=("mock-linear", "chronos-bolt-tiny"), default=[])
    run.add_argument("--chronos-dir", type=Path)
    run.add_argument("--memory-mib", type=int, default=4096, choices=range(512, 6145), metavar="512..6144")
    run.add_argument("--cpu-seconds", type=int, default=120, choices=range(10, 601), metavar="10..600")
    run.add_argument("--partition", choices=("development", "holdout"), default="development")
    run.add_argument("--window", type=int, default=6)
    run.add_argument("--horizon", type=int, default=2)
    run.add_argument("--scenario", action="append", choices=SCENARIOS)
    read = sub.add_parser("read")
    read.add_argument("journal", type=Path)
    read.add_argument("run_id")
    html = sub.add_parser("dashboard")
    html.add_argument("journal", type=Path)
    html.add_argument("run_id")
    html.add_argument("output", type=Path)
    html.add_argument("--bundle", type=Path, required=True)
    html.add_argument("--license", type=Path, required=True)
    args = parser.parse_args()
    sys.addaudithook(block_network)

    if args.operation == "validate":
        try:
            registry = load_registry(args.config)
        except (ValueError, TypeError, OSError):
            parser.error("invalid forecasting gateway configuration")
        print(json.dumps([
            {"provider": p.id, "models": sorted(p.models), "enabled": p.enabled,
             "protocol": p.protocol, "horizon_limit": p.forecast_max_horizon,
             "context_limit": p.forecast_context, "quantiles": p.forecast_quantiles,
             "point_statistic": p.forecast_point_statistic, "features": ["close"]}
            for p in registry.providers.values() if "forecast" in p.capabilities
        ], indent=2))
        return
    _validate_external_path(args.journal)
    if args.operation == "dashboard":
        _validate_external_path(args.output, args.journal)
        dashboard(args.journal, args.run_id, args.output, args.bundle, args.license)
        return
    if args.operation == "read":
        with closing(sqlite3.connect(args.journal.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            result = read_benchmark(db, args.run_id)
        if result is None:
            parser.error("forecast benchmark not found")
    else:
        if args.partition == "holdout" and "mock-linear" in args.models:
            parser.error("holdout supports local statistical or verified model execution")
        candidates = []
        statistic = "median" if "chronos-bolt-tiny" in args.models else "mean"
        if "mock-linear" in args.models:
            candidates.append(mock_candidate(statistic))
        if "chronos-bolt-tiny" in args.models:
            if args.chronos_dir is None or sys.platform != "linux":
                candidates.append(Candidate("amazon", MODEL, "local", None, REVISION, "median",
                                            unavailable="verified Chronos directory and Linux/WSL required"))
            else:
                candidates.append(local_chronos(args.chronos_dir, args.memory_mib, args.cpu_seconds))
        with closing(sqlite3.connect(args.journal, timeout=60)) as db:
            result = run_benchmark(db, candidates, window=args.window, horizon=args.horizon,
                                   partition=args.partition, scenarios=args.scenario or SCENARIOS, statistic=statistic)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
