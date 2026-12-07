"""POST /alerts: receives Alertmanager webhooks and puts each alert on the event bus.

Watchdog (heartbeat) alerts are never forwarded; a firing one is recorded as a
heartbeat, and the heartbeat checker opens a ticket if they stop arriving.
"""

from __future__ import annotations

import base64
import hmac
import json
import logging
from datetime import UTC, datetime

from . import aws
from .alerts import HEARTBEAT_ALERTNAME, from_alertmanager
from .store import DynamoStore

log = logging.getLogger()
log.setLevel(logging.INFO)


def _response(status: int, body: dict) -> dict:
    return {"statusCode": status, "headers": {"content-type": "application/json"}, "body": json.dumps(body)}


def request_body(event: dict) -> str:
    """An API Gateway request's body as text. Raises ValueError if base64 or UTF-8 decoding fails."""
    raw = event.get("body") or ""
    if event.get("isBase64Encoded"):
        try:
            raw = base64.b64decode(raw).decode()
        except ValueError as err:  # binascii.Error and UnicodeDecodeError are both ValueErrors
            raise ValueError("body is not valid base64-encoded UTF-8") from err
    return raw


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

    try:
        alerts = from_alertmanager(json.loads(request_body(event)))
    except ValueError as err:  # undecodable body, bad JSON, or InvalidPayload
        return _response(400, {"error": str(err)})

    now = datetime.now(UTC)
    store = DynamoStore(aws.table())
    # Only a firing Watchdog proves the pipeline is alive; a resolved one means it stopped.
    heartbeats = [a for a in alerts if a.alertname == HEARTBEAT_ALERTNAME and a.status == "firing"]
    for hb in heartbeats:
        store.record_heartbeat(hb.labels.get("env", "default"), now)

    forwarded = [a for a in alerts if a.alertname != HEARTBEAT_ALERTNAME]
    aws.publish(forwarded)
    log.info("received %d alerts: %d forwarded, %d heartbeats", len(alerts), len(forwarded), len(heartbeats))
    return _response(202, {"forwarded": len(forwarded), "heartbeats": len(heartbeats)})
