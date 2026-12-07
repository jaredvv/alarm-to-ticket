"""Scheduled dead man's switch.

Alertmanager's always-firing Watchdog alert arrives every few minutes. If it
stops, the monitoring pipeline itself is broken (Prometheus down, Alertmanager
down, network path lost), and every other alert has gone silent too. This
check raises a ticket for that, and resolves it when the heartbeat comes back.

Alertmanager only re-sends an unchanged firing alert every `repeat_interval`,
which defaults to 4h, so the Watchdog needs its own route that repeats well
inside MAX_SILENCE_MINUTES (default 10), or this check fires all day:

    route:
      routes:
        - matchers: ['alertname = "Watchdog"']
          receiver: tickets
          group_wait: 0s
          group_interval: 1m
          repeat_interval: 1m
"""

from __future__ import annotations

import logging
import os
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

from . import aws
from .alerts import Alert, fingerprint
from .store import DynamoStore

log = logging.getLogger()
log.setLevel(logging.INFO)

ALERTNAME = "MonitoringHeartbeatMissing"


def max_silence() -> timedelta:
    return timedelta(minutes=int(os.environ.get("MAX_SILENCE_MINUTES", "10")))


def heartbeat_alert(name: str, status: str, last_seen: str) -> Alert:
    labels = {"alertname": ALERTNAME, "env": name, "severity": "critical", "team": "observability"}
    return Alert(
        fingerprint=fingerprint(labels),
        status=status,
        alertname=ALERTNAME,
        labels=labels,
        annotations={"summary": f"No heartbeat from the '{name}' monitoring pipeline"},
        starts_at=last_seen,
        source="heartbeat-check",
    )


def check(
    store: DynamoStore, now: datetime, limit: timedelta, publish: Callable[[list[Alert]], None] = lambda _: None
) -> list[Alert]:
    """Publish the firing/resolved alerts that are due, then update each heartbeat's flag.

    Publishing comes first: if it fails, the flag is unchanged and the next run tries
    again. (The other way round, a failed publish would be forgotten for good, in
    exactly the kind of outage this check exists to report.)
    """
    changes: list[tuple[str, bool, Alert]] = []
    for hb in store.heartbeats():
        name = hb["pk"].removeprefix("heartbeat#")
        silent = now - datetime.fromisoformat(hb["last_seen"]) > limit
        if silent and not hb.get("missing"):
            changes.append((name, True, heartbeat_alert(name, "firing", hb["last_seen"])))
        elif not silent and hb.get("missing"):
            changes.append((name, False, heartbeat_alert(name, "resolved", hb["last_seen"])))
    publish([alert for _, _, alert in changes])
    for name, missing, _ in changes:
        store.set_heartbeat_missing(name, missing)
    return [alert for _, _, alert in changes]


def handler(event=None, context=None) -> int:
    changes = check(DynamoStore(aws.table()), datetime.now(UTC), max_silence(), publish=aws.publish)
    for c in changes:
        log.info("heartbeat %s %s", c.labels["env"], c.status)
    return len(changes)
