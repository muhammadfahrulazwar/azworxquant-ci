"""Isolated RC10 fixture evaluation. Run in the pinned RC10 virtual environment."""
import argparse
from importlib.metadata import version
import json
import os
from pathlib import Path
import sys

from azworxquant.v6.backtest import _run
from azworxquant.v6.smoke import require

PIN = "2.0.0rc10"


def require_environment():
    require(os.getenv("AQ_MODE", "paper") == "paper", "paper mode required")
    require(version("nautilus_trader") == PIN, "expected isolated RC10 environment")


def run(strategy_name, *, kill_switch=False, raw=None, on_closed_bar=None, on_fill=None):
    require_environment()
    if strategy_name not in {"S0", "S1", "S2"}:
        raise ValueError("expected S0, S1 or S2")
    return _run(strategy_name, kill_switch, raw, on_closed_bar, rc10=True, on_fill=on_fill)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--strategy", choices=("S0", "S1", "S2"), default="S1")
    parser.add_argument("--kill-switch", action="store_true")
    parser.add_argument("--database", type=Path, help="persist and reconcile a fixture simulation")
    args = parser.parse_args()

    def offline(event, _args):
        if event in {"socket.connect", "socket.getaddrinfo"}:
            raise RuntimeError("network forbidden during RC10 fixture evaluation")

    sys.addaudithook(offline)
    if args.database is not None:
        from azworxquant.v6.ledger import replay

        print(replay(args.database, args.strategy, kill_switch=args.kill_switch))
        return
    result = run(args.strategy, kill_switch=args.kill_switch)
    require(result == run(args.strategy, kill_switch=args.kill_switch), "non-deterministic replay")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
