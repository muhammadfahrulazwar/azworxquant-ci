"""Check reviewed source hashes and optionally query OSV for the test dependencies."""

import argparse
from hashlib import sha256
from importlib.metadata import PackageNotFoundError, version
import json
from pathlib import Path
import re
import subprocess
import sys
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
LOCKS = (
    "requirements-phase02-candidate.txt", "requirements-v6-analytics.txt",
    "requirements-v6-browser.txt", "requirements-v6-intelligence.txt", "requirements-v6-terminal.txt",
)


def verify_snapshot():
    reviewed = json.loads((ROOT / "SNAPSHOT_SHA256.json").read_bytes())
    paths = subprocess.check_output(["git", "ls-files", "-z"], cwd=ROOT).decode().split("\0")
    if (set(paths) - {"", "SNAPSHOT_SHA256.json"}) != reviewed.keys():
        raise SystemExit("Snapshot has an unreviewed or missing file")
    for path, digest in reviewed.items():
        if sha256((ROOT / path).read_bytes()).hexdigest() != digest:
            raise SystemExit(f"Snapshot digest mismatch: {path!r}")
    print(f"Verified {len(reviewed)} reviewed file hashes")


def verify_dependencies():
    packages = {}
    for lock in LOCKS:
        pins = re.findall(r"^([\w.-]+)==([^\s;]+)", (ROOT / lock).read_text(encoding="utf-8"), re.M)
        for name, pinned in pins:
            try:
                installed = version(name)
            except PackageNotFoundError:
                if name == "tzdata" and sys.platform != "win32":
                    continue
                raise SystemExit(f"Required dependency missing: {name}") from None
            if installed != pinned:
                raise SystemExit(f"Dependency version mismatch: {name}")
            packages[name] = pinned
    queries = [{"package": {"ecosystem": "PyPI", "name": name}, "version": pinned}
               for name, pinned in sorted(packages.items())]
    request = Request("https://api.osv.dev/v1/querybatch",
                      json.dumps({"queries": queries}).encode(), {"Content-Type": "application/json"})
    with urlopen(request, timeout=30) as response:
        results = json.load(response)["results"]
    if len(results) != len(queries):
        raise SystemExit("Incomplete dependency advisory response")
    vulnerable = [query["package"]["name"] for query, result in zip(queries, results, strict=True)
                  if result.get("vulns")]
    if vulnerable:
        raise SystemExit("Dependency advisories require review: " + ", ".join(vulnerable))
    print(f"OSV checked {len(queries)} pinned dependencies")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dependencies", action="store_true")
    args = parser.parse_args()
    verify_snapshot()
    if args.dependencies:
        verify_dependencies()


if __name__ == "__main__":
    main()
