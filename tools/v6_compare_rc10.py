"""Compare RC10 and V1 across separate Python processes and environments."""
import argparse
from decimal import Decimal
import json
import os
import subprocess
import sys


def cases(raw):
    lines = raw.splitlines()
    wide = lines.copy()
    wide[94] = b"20260105 092300150,2001.36,2001.96,0"
    gap = lines.copy()
    gap[95:97] = [b"20260105 092359900,1992.00,1992.20,0", b"20260105 092400000,1991.00,1991.20,0"]
    duplicate = lines[:2] + [lines[1].split(b",")[0] + b",1999.99,2000.21,0"] + lines[2:]
    return {
        "control": ("S0", raw, False),
        "round_trip": ("S1", raw, False),
        "kill_switch": ("S1", raw, True),
        "wide_spread": ("S1", b"\n".join(wide), False),
        "expired": ("S1", b"\n".join(lines[:93] + lines[95:]), False),
        "gap_stop": ("S1", b"\n".join(gap), False),
        "duplicate_time": ("S0", b"\n".join(duplicate), False),
    }


def collect(engine):
    from azworxquant.v6.backtest import FIXTURE, run

    if engine == "rc10":
        from azworxquant.v6.rc10 import run

    def offline(event, _args):
        if event in {"socket.connect", "socket.getaddrinfo"}:
            raise RuntimeError("network forbidden during fixture parity evaluation")

    sys.addaudithook(offline)
    results = {}
    for name, (strategy, raw, kill) in cases(FIXTURE.read_bytes()).items():
        first = run(strategy, raw=raw, kill_switch=kill)
        if first != run(strategy, raw=raw, kill_switch=kill):
            raise RuntimeError(f"{engine} {name} is not deterministic")
        results[name] = first
    print(json.dumps(results))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--collect", choices=("v1", "rc10"))
    parser.add_argument("--v1-python")
    parser.add_argument("--rc10-python")
    args = parser.parse_args()
    if args.collect:
        collect(args.collect)
        return
    if not (args.v1_python and args.rc10_python):
        parser.error("both isolated interpreters are required")
    runs = []
    for engine, python in (("v1", args.v1_python), ("rc10", args.rc10_python)):
        results = json.loads(subprocess.check_output(
            [python, "-m", "tools.v6_compare_rc10", "--collect", engine],
            env={**os.environ, "AQ_MODE": "paper"}, text=True,
        ))
        for result in results.values():
            del result["engine"]
            for field in ("cash_usd", "net_equity_usd", "net_pnl_usd", "max_drawdown_usd"):
                result[field] = Decimal(result[field])
        runs.append(results)
    for name, expected in runs[0].items():
        if expected != runs[1][name]:
            delta = {key: (value, runs[1][name][key]) for key, value in expected.items()
                     if value != runs[1][name][key]}
            raise RuntimeError(f"{name}: {delta}")
    print(f"V1/RC10 parity verified across {len(runs[0])} deterministic fixture scenarios")


if __name__ == "__main__":
    main()
