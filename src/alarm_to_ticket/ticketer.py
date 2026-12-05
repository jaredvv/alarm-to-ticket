"""Lambda entry points for the engine.

* handler: EventBridge target, one alert per event.
* sweep_handler: scheduled every minute; advances hold timers.

A Conflict (another invocation changed the same alert) propagates, so
EventBridge retries the event against fresh state; after its retries the
event lands in the DLQ, which is alarmed.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime

from . import runtime
from .alerts import Alert

log = logging.getLogger()
log.setLevel(logging.INFO)


def handler(event: dict, context=None) -> str:
    alert = Alert.from_detail(event["detail"])
    outcome = runtime.engine().on_alert(alert, datetime.now(UTC))
    log.info("%s %s: %s", alert.status, alert.alertname, outcome)
    return str(outcome)


def sweep_handler(event=None, context=None) -> list[str]:
    outcomes = [str(o) for o in runtime.engine().sweep(datetime.now(UTC))]
    for o in outcomes:
        log.info("sweep: %s", o)
    return outcomes
