"""EventBridge target: opens, deduplicates and closes tickets for alerts."""

from __future__ import annotations

import logging
import os
from datetime import UTC, datetime
from functools import cache

from . import aws
from .alerts import Alert
from .github import GitHubIssues, TicketSystem
from .routing import Router
from .store import AlertStore

log = logging.getLogger()
log.setLevel(logging.INFO)


class RetryLater(Exception):
    """Raised so EventBridge retries the event (its retry policy and DLQ apply)."""


def render_title(alert: Alert) -> str:
    severity = alert.labels.get("severity")
    return f"[{severity.upper()}] {alert.summary}" if severity else alert.summary


def render_body(alert: Alert) -> str:
    rows = "\n".join(f"| `{k}` | `{v}` |" for k, v in sorted(alert.labels.items()))
    details = "\n".join(f"> {v}" for k, v in alert.annotations.items() if k != "summary")
    source = f"[view in source]({alert.generator_url})" if alert.generator_url else "n/a"
    return (
        f"**{alert.summary}**\n\n"
        f"{details + chr(10) * 2 if details else ''}"
        f"- **Alert:** `{alert.alertname}`\n"
        f"- **Firing since:** {alert.starts_at or 'unknown'}\n"
        f"- **Source:** {source}\n\n"
        f"| label | value |\n|---|---|\n{rows}\n\n"
        "_Opened automatically by alarm-to-ticket. It closes itself when the alert resolves._\n\n"
        f"<!-- fingerprint: {alert.fingerprint} -->"
    )


def process(alert: Alert, store: AlertStore, tickets: TicketSystem, router: Router, now: datetime) -> str:
    """Apply one alert. Returns what happened, for logs and tests."""
    if alert.status == "firing":
        if not store.claim(alert.fingerprint, alert.alertname, now):
            store.touch(alert.fingerprint, now)
            return "deduplicated"
        route = router.route(alert)
        try:
            number = tickets.open(render_title(alert), render_body(alert), list(route.labels), list(route.assignees))
        except Exception:
            store.release(alert.fingerprint)  # let the retry claim it again
            raise
        store.mark_open(alert.fingerprint, number)
        return f"opened #{number}"

    item = store.get(alert.fingerprint)
    if item is None:
        return "ignored (never ticketed)"
    if item["state"] != "open":
        # The firing event is still being processed; try again shortly.
        raise RetryLater(f"{alert.fingerprint} is {item['state']}")
    number = int(item["issue"])
    tickets.comment(number, f"Resolved at {alert.ends_at or now.isoformat(timespec='seconds')}. Closing.")
    tickets.close(number)
    store.release(alert.fingerprint)
    return f"closed #{number}"


@cache
def _tickets() -> GitHubIssues:
    return GitHubIssues(repo=os.environ["GITHUB_REPO"], token=aws.secrets()["github_token"])


@cache
def _router() -> Router:
    return Router.from_file()


def handler(event: dict, context=None) -> str:
    alert = Alert.from_detail(event["detail"])
    result = process(alert, AlertStore(aws.table()), _tickets(), _router(), datetime.now(UTC))
    log.info("%s %s %s: %s", alert.status, alert.alertname, alert.fingerprint, result)
    return result
