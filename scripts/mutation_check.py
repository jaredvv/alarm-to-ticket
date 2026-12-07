#!/usr/bin/env python3
"""Small, dependency-free mutation test for the engine, store, routing, maintenance and auth code.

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
NL = "\n"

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
        'elif rec.state == "folded" and self._orphaned(rec):',
        "elif False:",
        "orphaned children never get their own ticket",
    ),
    (
        "engine.py",
        " or parent.issue != rec.parent_issue",
        "",
        "child stays folded under a parent that closed and re-fired",
    ),
    ("engine.py", "        self._link_children(rec, number)" + NL, "", "earlier downstream tickets not linked to root"),
    # maintenance
    (
        "engine.py",
        "            window = self._suppressed_by(rec.labels, now)" + NL + "            if window:" + NL,
        "            window = None" + NL + "            if window:" + NL,
        "maintenance windows ignored on arrival",
    ),
    (
        "engine.py",
        "        window = self._suppressed_by(rec.labels, now)" + NL + "        if window:" + NL,
        "        window = None" + NL + "        if window:" + NL,
        "window created after the alert doesn't cover it",
    ),
    ("store.py", "return bool(self.match)", "return True", "an unscoped window suppresses everything"),
    ("store.py", "<= now < datetime", "<= now <= datetime", "window still active at its end time"),
    (
        "maintenance.py",
        "covered = impact(topology, nodes).down",
        "pass",
        "include_downstream ignored",
    ),
    (
        "maintenance.py",
        "if ends - starts > MAX_WINDOW:",
        "if ends - starts > MAX_WINDOW * 2:",
        "window length limit not enforced",
    ),
    (
        "maintenance.py",
        "        created_by=created_by,",
        '        created_by=str(body.get("created_by", created_by)),',
        "audit trail taken from the request body",
    ),
    (
        "maintenance.py",
        "operator_for(bearer(headers), aws.operator_secret())",
        'operator_for(bearer(headers), {"token": aws.secrets()["webhook_token"]})',
        "maintenance API accepts the webhook token",
    ),
    # concurrency
    (
        "store.py",
        "current.version != record.version:"
        + NL
        + "            raise Conflict(record.fingerprint)"
        + NL
        + "        record.version += 1",
        "False:" + NL + "            raise Conflict(record.fingerprint)" + NL + "        record.version += 1",
        "memory store save ignores versions",
    ),
    (
        "store.py",
        "current.version != record.version:"
        + NL
        + "            raise Conflict(record.fingerprint)"
        + NL
        + "        del self.records",
        "False:" + NL + "            raise Conflict(record.fingerprint)" + NL + "        del self.records",
        "memory store delete ignores versions",
    ),
    (
        "store.py",
        'UpdateExpression="SET doc = :doc, version = :next, expires_at = :exp",  # pragma: no mutate'
        + NL
        + '                ConditionExpression="version = :expected",',
        'UpdateExpression="SET doc = :doc, version = :next, expires_at = :exp",  # pragma: no mutate'
        + NL
        + '                ConditionExpression="version >= :expected",',
        "dynamo store accepts stale writes",
    ),
    (
        "store.py",
        'ConditionExpression="version = :expected",'
        + NL
        + '                ExpressionAttributeValues={":expected": record.version},',
        'ConditionExpression="version >= :expected",'
        + NL
        + '                ExpressionAttributeValues={":expected": record.version},',
        "dynamo store accepts stale deletes",
    ),
    ("engine.py", "                rec = fresh" + NL, "", "conflict retry re-applies onto stale state"),
    (
        "engine.py",
        '            fresh.state = "closing"' + NL + "            self.store.save(fresh)" + NL,
        "",
        "re-fire during the GitHub close is lost",
    ),
    (
        "engine.py",
        "return parse_ts(alert.starts_at) <= parse_ts(tomb)",
        "return False",
        "late firing for a resolved episode opens a ticket",
    ),
    (
        "engine.py",
        "self.store.put_tombstone(alert.fingerprint, alert.starts_at, now)",
        "pass",
        "resolve that arrives first is forgotten",
    ),
    (
        "engine.py",
        "rec.occurrences += 1" + NL + "        self._track_episode(rec, alert.starts_at)" + NL,
        "rec.occurrences += 1" + NL,
        "a re-fire's ticket closes with the first episode's tombstone, so its late firing opens a new one",
    ),
    (
        "engine.py",
        "if self._before(alert.starts_at, rec.starts_at):",
        "if False:",
        "a resolve redelivered from an earlier episode closes the current one",
    ),
    (
        "store.py",
        "if old is None or start_micros(old) <= new:",
        "if True:",
        "memory store tombstone moves back to an earlier episode",
    ),
    (
        "store.py",
        'ConditionExpression="attribute_not_exists(starts_us) or starts_us <= :us",',
        'ConditionExpression="attribute_not_exists(starts_us) or :us = :us",',
        "dynamo store tombstone moves back to an earlier episode",
    ),
    # failure isolation and liveness
    (
        "engine.py",
        "                except Exception as err:",
        "                except ValueError as err:",
        "one failing record stops the whole sweep",
    ),
    (
        "engine.py",
        "            except TicketGone:" + NL + "                log.info",
        "            except KeyError:" + NL + "                log.info",
        "a deleted issue wedges its record",
    ),
    (
        "engine.py",
        "return self.clock() - self._started >= budget.total_seconds()",
        "return False",
        "sweep ignores its time budget",
    ),
    (
        "engine.py",
        "                if self._out_of_time():" + NL + "                    # Linking",
        "                if False:" + NL + "                    # Linking",
        "linking a root cause to many tickets runs the sweep past its timeout",
    ),
    (
        "store.py",
        '":exp": int((datetime.fromisoformat(record.last_seen)',
        '":exp": int((datetime.fromisoformat(record.first_seen)',
        "long-lived alerts expire under their ticket",
    ),
    (
        "heartbeat.py",
        "    publish([alert for _, _, alert in changes])"
        + NL
        + "    for name, missing, _ in changes:"
        + NL
        + "        store.set_heartbeat_missing(name, missing)"
        + NL,
        "    for name, missing, _ in changes:"
        + NL
        + "        store.set_heartbeat_missing(name, missing)"
        + NL
        + "    publish([alert for _, _, alert in changes])"
        + NL,
        "failed heartbeat publish is forgotten",
    ),
    (
        "ingest.py",
        ' and a.status == "firing"]',
        "]",
        "a resolved Watchdog counts as a heartbeat",
    ),
    (
        "ingest.py",
        "hmac.compare_digest(supplied.encode(), expected.encode())",
        "hmac.compare_digest(supplied, expected)",
        "non-ASCII token crashes auth",
    ),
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
