#!/usr/bin/env python3
"""Print a Markdown summary of a `go test -json` run.

Usage: test-summary.py <run.jsonl> <title> [--min-coverage N]
"""

import argparse
import json
import re
from pathlib import Path

COVERAGE = re.compile(r"coverage:\s+([0-9.]+)% of statements")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("events", type=Path)
    parser.add_argument("title")
    parser.add_argument("--min-coverage", type=float)
    args = parser.parse_args()

    tests = {}
    packages = {}
    coverage = {}
    lines = args.events.read_text(encoding="utf-8", errors="ignore").splitlines() if args.events.exists() else []
    for raw in lines:
        try:
            event = json.loads(raw)
        except json.JSONDecodeError:
            continue
        package, test, action = event.get("Package", ""), event.get("Test", ""), event.get("Action", "")
        if test and action in {"pass", "fail", "skip"}:
            tests[(package, test)] = action
        if package and not test and action in {"pass", "fail", "skip"}:
            packages[package] = action
        found = COVERAGE.search(event.get("Output", ""))
        if found and "/internal/" in package:
            coverage[package] = float(found.group(1))

    results = list(tests.values())
    print(f"## {args.title}\n")
    print(f"- Passed: **{results.count('pass')}**")
    print(f"- Failed: **{results.count('fail')}**")
    print(f"- Skipped: **{results.count('skip')}**")
    print(f"- Packages: **{len(packages)}**")
    failed = sorted(f"{package} {test}" for (package, test), action in tests.items() if action == "fail")
    if failed:
        print("\n### Failed tests\n")
        for name in failed:
            print(f"- `{name}`")

    if args.min_coverage is None or not coverage:
        return
    below = sum(1 for value in coverage.values() if value < args.min_coverage)
    if below:
        print(f"\n> **{below}** package(s) below {args.min_coverage:g}% coverage")
    print("\n### Coverage by internal package\n\n| Package | Coverage |\n| --- | ---: |")
    for package, value in sorted(coverage.items()):
        flag = " :warning:" if value < args.min_coverage else ""
        print(f"| `{package}` | {value:.1f}%{flag} |")


if __name__ == "__main__":
    main()
