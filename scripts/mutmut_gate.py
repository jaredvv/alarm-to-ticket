#!/usr/bin/env python3
"""Summarize a finished `mutmut run` and fail if any mutant was not caught.

A timeout counts as caught: the tests noticed the change (usually a property
test that stopped terminating) even though they didn't fail fast.

    mutmut run && python scripts/mutmut_gate.py [--min-percent N]

--min-percent (default 100) lets a codebase with known survivors ratchet up from a
recorded baseline instead of failing until every last mutant is dead.
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from collections import Counter

CAUGHT = {"killed", "timeout"}


def main() -> int:
    sys.stdout.reconfigure(encoding="utf-8")  # mutant names contain non-ASCII
    ap = argparse.ArgumentParser()
    ap.add_argument("--min-percent", type=float, default=100.0)
    args = ap.parse_args()
    out = subprocess.run(["mutmut", "results", "--all", "true"], capture_output=True, check=True).stdout.decode("utf-8")
    statuses = {}
    for line in out.splitlines():
        name, sep, status = line.strip().rpartition(": ")
        if sep:
            statuses[name] = status.strip()
    if not statuses:
        print("no mutmut results found; did `mutmut run` complete?")
        return 2
    counts = Counter(statuses.values())
    caught = sum(counts[s] for s in CAUGHT)
    pct = 100 * caught / len(statuses)
    print(f"mutmut: {caught}/{len(statuses)} mutants caught, {pct:.1f}% ({dict(counts)})")
    missed = sorted(n for n, s in statuses.items() if s not in CAUGHT)
    for name in missed:
        print(f"  {statuses[name]:10} {name}   (see: mutmut show {name})")
    if pct < args.min_percent:
        print(f"below the {args.min_percent:g}% floor")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
