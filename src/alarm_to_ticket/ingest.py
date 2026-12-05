"""POST /alerts: receives Alertmanager webhooks and puts each alert on the event bus.

Watchdog (heartbeat) alerts are recorded instead of forwarded; the heartbeat
checker opens a ticket if they stop arriving.
"""

from __future__ import annotations

import base64
import hmac
import json
import logging
from datetime import UTC, datetime

from . import aws
from .alerts import HEARTBEAT_ALERTNAME, InvalidPayload, from_alertmanager
from .store import DynamoStore

log = logging.getLogger()
log.setLevel(logging.INFO)


def _response(status: int, body: dict) -> dict:
    return {"statusCode": status, "headers": {"content-type": "application/json"}, "body": json.dumps(body)}


def bearer(headers: dict) -> str:
    return (headers.get("authorization") or "").removeprefix("Bearer ").strip()


def token_matches(supplied: str, expected: str) -> bool:
    # Constant-time, and on bytes: compare_digest rejects non-ASCII str with TypeError (a 500).
    return bool(supplied) and bool(expected) and hmac.compare_digest(supplied.encode(), expected.encode())


def authorized(headers: dict) -> bool:
    return token_matches(bearer(headers), aws.secrets()["webhook_token"])


def handler(event: dict, context=None) -> dict:
    headers = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
    if not authorized(headers):
        return _response(401, {"error": "unauthorized"})

    raw = event.get("body") or ""
    if event.get("isBase64Encoded"):
        raw = base64.b64decode(raw).decode()
    try:
        alerts = from_alertmanager(json.loads(raw))
    except (json.JSONDecodeError, InvalidPayload) as err:
        return _response(400, {"error": str(err)})

    now = datetime.now(UTC)
    store = DynamoStore(aws.table())
    heartbeats = [a for a in alerts if a.alertname == HEARTBEAT_ALERTNAME]
    for hb in heartbeats:
        store.record_heartbeat(hb.labels.get("env", "default"), now)

    forwarded = [a for a in alerts if a.alertname != HEARTBEAT_ALERTNAME]
    aws.publish(forwarded)
    log.info("received %d alerts: %d forwarded, %d heartbeats", len(alerts), len(forwarded), len(heartbeats))
    return _response(202, {"forwarded": len(forwarded), "heartbeats": len(heartbeats)})
