"""Local staged-file and hosted tracked-file checks. Findings omit matched values."""

import argparse
from pathlib import PurePosixPath
import re
import subprocess

PRIVATE_SUFFIXES = (
    ".pem", ".key", ".p12", ".pfx", ".kdbx", ".gguf", ".safetensors",
    ".pt", ".pth", ".onnx", ".parquet", ".duckdb", ".zip", ".tar", ".gz",
)
SIGNATURES = (
    ("private-key", rb"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    ("credential-format", rb"\b(?:gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{40,}|"
     rb"AKIA[A-Z0-9]{16}|sk-proj-[A-Za-z0-9_-]{26,}|sk-ant-api[0-9]+-[A-Za-z0-9_-]{26,})\b"),
)


def git(*args):
    return subprocess.check_output(["git", *args])


def issues(path, data):
    file = PurePosixPath(path)
    directory_names = {part.lower() for part in file.parts[:-1]}
    name = file.name.lower()
    if directory_names & {"private", "captures", ".credentials", "release-output"}:
        yield "private-directory"
    if (name != ".env.example" and (name == ".env" or name.startswith(".env."))) or (
        name.endswith(PRIVATE_SUFFIXES) or ".sqlite" in name
    ):
        yield "restricted-file-type"
    for category, pattern in SIGNATURES:
        if re.search(pattern, data):
            yield category


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    scope = parser.add_mutually_exclusive_group(required=True)
    scope.add_argument("--staged", action="store_true")
    scope.add_argument("--tracked", action="store_true")
    args = parser.parse_args()
    entries = (git("diff", "--cached", "--name-only", "--diff-filter=ACMR", "-z")
               if args.staged else git("ls-files", "-z"))
    count = 0
    for raw in entries.split(b"\0"):
        if raw:
            path = raw.decode()
            for category in issues(path, git("show", ":" + path)):
                print(f"{category}: {path!r}")
                count += 1
    print(f"Privacy guard findings: {count}")
    return int(count > 0)


if __name__ == "__main__":
    raise SystemExit(main())
