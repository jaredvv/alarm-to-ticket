#!/usr/bin/env python3
"""Generate examples/storm.jsonl: a synthetic day of alerts on examples/topology.yml.

Deterministic, so the replay numbers in the README are reproducible:

    python examples/make_storm.py > examples/storm.jsonl
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

DAY = datetime(2026, 3, 2, tzinfo=UTC)
KIND_ALERT = {
    "firewall": "DeviceDown",
    "switch": "DeviceDown",
    "router": "DeviceDown",
    "power": "PowerFeedLost",
    "circuit": "CircuitDown",
    "path": "PathDown",
    "ap-group": "WirelessDegraded",
    "service": "ServiceDegraded",
}
KINDS = {
    "br1-fw": "firewall", "br1-vpn": "path", "br1-aps": "ap-group", "br1-users": "service",
    "br1-core": "switch", "br1-access-1": "switch", "br1-access-2": "switch",
    "hub-access-3": "switch", "hub-aps-office": "ap-group", "hub-office-users": "service",
    "hub-power-a": "power", "hub-border-1": "router", "hub-dx-1": "circuit", "hub-fw-a": "firewall",
    "hub-spine-1": "switch", "hub-oob-lte": "circuit",
}  # fmt: skip
SEVERITY = {"service": "major", "power": "major", "firewall": "critical"}
events: list[dict] = []


def at(h: int, m: int, s: int = 0) -> datetime:
    return DAY + timedelta(hours=h, minutes=m, seconds=s)


def alert(t: datetime, node: str, status: str) -> None:
    kind = KINDS[node]
    labels = {
        "alertname": KIND_ALERT[kind],
        "node": node,
        "site": node.split("-")[0].replace("br1", "branch1"),
        "team": "network",
        "severity": SEVERITY.get(kind, "minor"),
    }
    events.append(
        {
            "at": t.isoformat(),
            "alert": {"status": status, "labels": labels, "annotations": {"summary": f"{node}: {labels['alertname']}"}},
        }
    )


def outage(start: datetime, nodes_with_delay: list[tuple[str, int]], minutes: float, repeat_every: int = 300) -> None:
    """Fire each node after its delay, re-notify every `repeat_every` s like Alertmanager, resolve together."""
    end = start + timedelta(minutes=minutes)
    for node, delay in nodes_with_delay:
        t = start + timedelta(seconds=delay)
        while t < end:
            alert(t, node, "firing")
            t += timedelta(seconds=repeat_every)
        alert(end + timedelta(seconds=delay % 20), node, "resolved")


# 09:00 branch firewall dies. Downstream alerts arrive first, in no useful order.
outage(at(9, 0), [("br1-users", 5), ("br1-aps", 12), ("br1-vpn", 20), ("br1-fw", 31)], minutes=25)

# 10:00 a hub access switch flaps: four 30-second blips, then three longer drops.
t = at(10, 0)
for _ in range(4):
    outage(t, [("hub-access-3", 0), ("hub-aps-office", 8)], minutes=0.5)
    t += timedelta(seconds=90)
for _ in range(3):
    outage(t, [("hub-access-3", 0), ("hub-aps-office", 8), ("hub-office-users", 15)], minutes=4)
    t += timedelta(minutes=6)

# 11:00 planned reboot of the branch core, with a window covering everything behind it.
events.append(
    {
        "at": at(10, 58).isoformat(),
        "maintenance": {
            "nodes": ["br1-core"],
            "include_downstream": True,
            "duration_minutes": 45,
            "reason": "branch core switch firmware upgrade",
        },
    }
)
nodes = [("br1-core", 0), ("br1-access-1", 6), ("br1-access-2", 7), ("br1-aps", 15), ("br1-users", 22)]
outage(at(11, 10), nodes, minutes=8)
# The second reboot runs past the end of the window (11:43). Still down at 11:45, so it must be ticketed.
outage(at(11, 40), nodes, minutes=15)

# 13:00 hub loses one power feed. Survivable, but four devices go dark at once.
outage(at(13, 0), [("hub-power-a", 3), ("hub-border-1", 9), ("hub-spine-1", 10), ("hub-fw-a", 11), ("hub-dx-1", 14)],
       minutes=40)  # fmt: skip

# 15:00 an out-of-band circuit drops and stays down for the rest of the replay.
alert(at(15, 0), "hub-oob-lte", "firing")
for k in range(1, 7):
    alert(at(15, 0) + timedelta(minutes=5 * k), "hub-oob-lte", "firing")

for e in sorted(events, key=lambda e: e["at"]):
    print(json.dumps(e, separators=(",", ":")))
