"""Replay a recorded alert stream through the engine, offline.

    python -m alarm_to_ticket.replay examples/storm.jsonl --topology examples/topology.yml

Each JSONL line is one of:

    {"at": "2026-03-02T09:00:05+00:00", "alert": {"status": "firing", "labels": {...}, "annotations": {...}}}
    {"at": "...", "maintenance": {"nodes": ["br1-core"], "include_downstream": true,
                                   "duration_minutes": 45, "reason": "..."}}

The same stream also runs through a baseline: the engine with no holds, no
topology and no maintenance windows, which is how v1 of this project behaved
(dedupe, open on fire, close on resolve). Comparing the two shows what each
feature is worth on real traffic, before anything is enabled in production.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

from .alerts import Alert, fingerprint
from .engine import Engine, Settings
from .maintenance import plan
from .routing import Router
from .store import MemoryStore

SWEEP_EVERY = timedelta(seconds=60)


@dataclass
class RecordingTickets:
    issues: dict[int, dict] = field(default_factory=dict)

    def open(self, title, body, labels, assignees):
        number = len(self.issues) + 1
        self.issues[number] = {"title": title, "body": body, "labels": list(labels), "comments": [], "state": "open"}
        return number

    def comment(self, number, body):
        self.issues[number]["comments"].append(body)

    def add_labels(self, number, labels):
        self.issues[number]["labels"] += [x for x in labels if x not in self.issues[number]["labels"]]

    def close(self, number):
        self.issues[number]["state"] = "closed"


@dataclass
class Event:
    at: datetime
    alert: Alert | None = None
    maintenance: dict | None = None


def load_events(path: Path) -> list[Event]:
    events = []
    for line_no, line in enumerate(path.read_text().splitlines(), start=1):
        if not line.strip():
            continue
        raw = json.loads(line)
        at = datetime.fromisoformat(raw["at"])
        if "alert" in raw:
            a = raw["alert"]
            labels = a["labels"]
            events.append(
                Event(
                    at,
                    alert=Alert(
                        fingerprint=a.get("fingerprint") or fingerprint(labels),
                        status=a["status"],
                        alertname=labels["alertname"],
                        labels=labels,
                        annotations=a.get("annotations", {}),
                        starts_at=a.get("startsAt"),
                    ),
                )
            )
        elif "maintenance" in raw:
            events.append(Event(at, maintenance=raw["maintenance"]))
        else:
            raise ValueError(f"line {line_no}: expected 'alert' or 'maintenance'")
    return sorted(events, key=lambda e: e.at)


@dataclass
class Run:
    tickets: RecordingTickets
    actions: Counter


def run(events: list[Event], engine: Engine, use_maintenance: bool = True) -> Run:
    actions: Counter = Counter()
    if not events:
        return Run(engine.tickets, actions)
    clock = events[0].at
    end = events[-1].at + engine.settings.open_hold + engine.settings.close_hold + 2 * SWEEP_EVERY

    def sweep_until(t: datetime) -> None:
        nonlocal clock
        while clock + SWEEP_EVERY <= t:
            clock += SWEEP_EVERY
            for o in engine.sweep(clock):
                actions[o.action] += 1

    for ev in events:
        sweep_until(ev.at)
        if ev.alert:
            actions[engine.on_alert(ev.alert, ev.at).action] += 1
        elif ev.maintenance and use_maintenance:
            engine.store.put_suppression(plan(ev.maintenance, engine.topology, ev.at))
    sweep_until(end)
    return Run(engine.tickets, actions)


def compare(events: list[Event], topology=None, settings: Settings | None = None) -> tuple[Run, Run]:
    router = Router.from_file()
    baseline = Engine(MemoryStore(), RecordingTickets(), router, None, Settings(timedelta(0), timedelta(0)))
    # `or Settings()` and `False` have equivalent mutants (Engine defaults to Settings(); None is falsy).
    upgraded = Engine(MemoryStore(), RecordingTickets(), router, topology, settings or Settings())  # pragma: no mutate
    return run(events, baseline, use_maintenance=False), run(events, upgraded)  # pragma: no mutate


def report(events: list[Event], base: Run, new: Run) -> str:
    alerts = [e.alert for e in events if e.alert]
    firing = sum(1 for a in alerts if a.status == "firing")
    b, n = len(base.tickets.issues), len(new.tickets.issues)
    pct = f"{100 * (b - n) / b:.0f}% fewer" if b else "n/a"
    lines = [
        f"{len(alerts)} alert notifications ({firing} firing) across {len({a.fingerprint for a in alerts})} alerts",
        "",
        f"  baseline (v1: open on fire, close on resolve):  {b} tickets",
        f"  engine (holds, folding, maintenance):           {n} tickets  ({pct})",
        "",
        "  what the engine did instead of opening tickets:",
        f"    absorbed during open hold   {new.actions['absorbed']}",
        f"    folded into a parent        {new.actions['folded']}",
        f"    suppressed by maintenance   {new.actions['suppressed']}",
        f"    re-fired onto same ticket   {new.actions['refired']}",
        "",
        "  tickets opened:",
    ]
    for number, issue in new.tickets.issues.items():
        folded = sum(1 for c in issue["comments"] if c.startswith("Also down"))
        extra = f", {folded} folded in" if folded else ""
        flap = ", flapping" if "flapping" in issue["labels"] else ""
        lines.append(f"    #{number} {issue['title']}  ({issue['state']}{extra}{flap})")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        prog="replay", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("events", type=Path)
    ap.add_argument("--topology", type=Path)
    ap.add_argument("--open-hold", type=int, default=120, help="seconds (default 120)")
    ap.add_argument("--close-hold", type=int, default=300, help="seconds (default 300)")
    args = ap.parse_args(argv)

    topology = None
    if args.topology:
        from blast_radius import load

        topology = load(args.topology)
    settings = Settings(timedelta(seconds=args.open_hold), timedelta(seconds=args.close_hold))
    events = load_events(args.events)
    base, new = compare(events, topology, settings)
    print(report(events, base, new))
    return 0


if __name__ == "__main__":
    sys.exit(main())
