"""Run synthetic regressions and publish test outcomes without copying test output."""

import html
import json
import os
from pathlib import Path
import unittest


def main():
    suite = unittest.defaultTestLoader.discover("tests")
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    outcomes = {
        "tests_run": result.testsRun,
        "skipped": [{"test": test.id(), "reason": reason} for test, reason in result.skipped],
        "failures": [test.id() for test, _ in result.failures],
        "errors": [test.id() for test, _ in result.errors],
        "unexpected_successes": [test.id() for test in result.unexpectedSuccesses],
    }
    Path("ci-test-outcomes.json").write_text(json.dumps(outcomes, indent=2) + "\n", encoding="utf-8")
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with Path(summary).open("a", encoding="utf-8") as stream:
            stream.write("## Synthetic regressions\n\n")
            stream.write(f"{result.testsRun} run, {len(result.failures)} failures, "
                         f"{len(result.errors)} errors, {len(result.skipped)} skipped.\n\n")
            for entry in outcomes["skipped"]:
                test = html.escape(entry["test"])
                reason = html.escape(entry["reason"]).replace("\n", " ")
                stream.write(f"- `{test}` — {reason}\n")
    return int(not result.wasSuccessful() or result.testsRun == 0)


if __name__ == "__main__":
    raise SystemExit(main())
