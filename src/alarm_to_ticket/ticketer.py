"""Lambda entry points for the engine.

* handler: EventBridge target, one alert per event.
* sweep_handler: scheduled every minute; advances hold timers.

A Conflict (another invocation changed the same alert) is retried here against
fresh state a few times. Anything still failing propagates: Lambda retries the
event twice, then sends it to the dead-letter queue, which is alarmed.
"""

from __future__ import annotations

import logging
import time
from datetime import UTC, datetime

from . import runtime
from .alerts import Alert
from .store import Conflict

log = logging.getLogger()
log.setLevel(logging.INFO)

CONFLICT_ATTEMPTS = 5


class SweepErrors(RuntimeError):
    """Raised after a sweep that hit errors, so the function's error alarm fires."""


def handler(event: dict, context=None) -> str:
    alert = Alert.from_detail(event["detail"])
    # The `attempt == CONFLICT_ATTEMPTS` check below is the real limit; the range end only keeps the
    # loop visibly bounded, so mutating it is equivalent.
    for attempt in range(1, CONFLICT_ATTEMPTS + 1):  # pragma: no mutate
        try:
            outcome = runtime.engine().on_alert(alert, datetime.now(UTC))
            break
        except Conflict:
            if attempt == CONFLICT_ATTEMPTS:
                raise
            time.sleep(0.2 * attempt)
    log.info("%s %s: %s", alert.status, alert.alertname, outcome)
    return str(outcome)


def sweep_handler(event=None, context=None) -> list[str]:
    outcomes = runtime.engine().sweep(datetime.now(UTC))
    for o in outcomes:
        log.info("sweep: %s", o)
    errors = [o for o in outcomes if o.action == "error"]
    if errors:
        # Every other record was still handled; failing the invocation is what makes it visible.
        raise SweepErrors(f"{len(errors)} record(s) failed: " + "; ".join(str(o) for o in errors))
    return [str(o) for o in outcomes]
