#!/usr/bin/env python3
"""Small, dependency-free mutation test for the engine, store, routing and maintenance code.

Plants one deliberate bug at a time, runs the tests, and expects them to fail.
A mutant that survives means the tests can't tell the buggy code from the
real one. Exits non-zero if any mutant survives.

    python scripts/mutation_check.py
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "src" / "alarm_to_ticket"

# (file, original snippet, mutated snippet, what the bug means)
MUTANTS = [
    # hold timers
    (
        "engine.py",
        "rec.pending_since) >= self.settings.open_hold",
        "rec.pending_since) > self.settings.open_hold",
        "open hold off by one",
    ),
    (
        "engine.py",
        "rec.resolved_at) >= self.settings.close_hold",
        "rec.resolved_at) > self.settings.close_hold",
        "close hold off by one",
    ),
    (
        "engine.py",
        "if rec.flaps == self.settings.flap_threshold:",
        "if rec.flaps > self.settings.flap_threshold:",
        "flapping label applied late",
    ),
    (
        "engine.py",
        'rec.state = "folded" if rec.parent else "open"',
        'rec.state = "open"',
        "re-fired child escapes its parent ticket",
    ),
    # folding and ordering
    (
        "engine.py",
        'if parent and parent.state == "pending":',
        "if False:",
        "children open tickets before their pending root",
    ),
    (
        "engine.py",
        "sorted(ready, key=self._topo_rank)",
        "sorted(ready, key=lambda r: r.fingerprint)",
        "activation ignores topology order",
    ),
    (
        "engine.py",
        'elif rec.state == "folded" and rec.parent not in records:',
        "elif False:",
        "orphaned children never get their own ticket",
    ),
    ("engine.py", "        self._link_children(rec, number)\n", "", "earlier downstream tickets not linked to root"),
    # maintenance
    ("engine.py", "window = self._suppressed_by(rec.labels, now)", "window = None", "maintenance windows ignored"),
    ("store.py", "return bool(self.match)", "return True", "an unscoped window suppresses everything"),
    ("store.py", "<= now < datetime", "<= now <= datetime", "window still active at its end time"),
    ("maintenance.py", "covered |= impact(topology, nodes).down", "pass", "include_downstream ignored"),
    (
        "maintenance.py",
        "if ends - starts > MAX_WINDOW:",
        "if ends - starts > MAX_WINDOW * 2:",
        "window length limit not enforced",
    ),
    # concurrency
    (
        "store.py",
        "if current is None or current.version != record.version:",
        "if current is None:",
        "memory store ignores versions",
    ),
    (
        "store.py",
        'ConditionExpression="version = :expected"',
        'ConditionExpression="version >= :expected"',
        "dynamo store accepts stale writes",
    ),
    ("engine.py", "                rec = fresh\n", "", "conflict retry re-applies onto stale state"),
    # severity
    ("routing.py", 'sev = min(sev, rule["sev"])', 'sev = rule["sev"]', "impact can lower severity"),
    ("routing.py", 'key=lambda r: -r["min_weight"]', 'key=lambda r: r["min_weight"]', "lowest impact rule wins"),
]


def run_tests() -> bool:
    proc = subprocess.run(
        # test_stack only synthesizes CloudFormation: slow, and no mutant here can affect it.
        [sys.executable, "-m", "pytest", "-x", "-q", "-p", "no:cacheprovider", "--ignore=tests/test_stack.py"],
        cwd=ROOT,
        capture_output=True,
    )
    return proc.returncode == 0


def main() -> int:
    if not run_tests():
        print("test suite fails on unmutated code; fix that first")
        return 2
    survivors = []
    for filename, original, mutated, meaning in MUTANTS:
        path = SRC / filename
        source = path.read_bytes()  # bytes: keep line endings exactly as they are
        if source.count(original.encode()) != 1:
            print(f"SKIP  {filename}: snippet not found exactly once: {original!r}")
            survivors.append(meaning)
            continue
        path.write_bytes(source.replace(original.encode(), mutated.encode()))
        try:
            killed = not run_tests()
        finally:
            path.write_bytes(source)
        print(f"{'KILLED' if killed else 'SURVIVED':8}  {filename}: {meaning}")
        if not killed:
            survivors.append(meaning)
    print(f"\n{len(MUTANTS) - len(survivors)}/{len(MUTANTS)} mutants killed")
    return 1 if survivors else 0


if __name__ == "__main__":
    sys.exit(main())
