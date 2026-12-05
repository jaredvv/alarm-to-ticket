"""Scheduled dead man's switch.

Alertmanager's always-firing Watchdog alert arrives every few minutes. If it
stops, the monitoring pipeline itself is broken (Prometheus down, Alertmanager
down, network path lost), and every other alert has gone silent too. This
check raises a ticket for that, and resolves it when the heartbeat comes back.
"""

from __future__ import annotations

import logging
import os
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
        annotations={
            "summary": f"No heartbeat from the '{name}' monitoring pipeline",
            "description": f"Last Watchdog alert received at {last_seen}. "
            "Alerts from this environment are not reaching us.",
        },
        starts_at=last_seen,
        source="heartbeat-check",
    )


def check(store: DynamoStore, now: datetime, limit: timedelta) -> list[Alert]:
    """Return the firing/resolved alerts to publish, updating each heartbeat's flag."""
    changes = []
    for hb in store.heartbeats():
        name = hb["pk"].removeprefix("heartbeat#")
        silent = now - datetime.fromisoformat(hb["last_seen"]) > limit
        if silent and not hb.get("missing"):
            store.set_heartbeat_missing(name, True)
            changes.append(heartbeat_alert(name, "firing", hb["last_seen"]))
        elif not silent and hb.get("missing"):
            store.set_heartbeat_missing(name, False)
            changes.append(heartbeat_alert(name, "resolved", hb["last_seen"]))
    return changes


def handler(event=None, context=None) -> int:
    changes = check(DynamoStore(aws.table()), datetime.now(UTC), max_silence())
    aws.publish(changes)
    for c in changes:
        log.info("heartbeat %s %s", c.labels["env"], c.status)
    return len(changes)
