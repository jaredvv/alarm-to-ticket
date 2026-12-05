"""AWS clients and settings, created once per Lambda container."""

from __future__ import annotations

import json
import os
import time
from functools import cache

import boto3

from .alerts import EVENT_DETAIL_TYPE, EVENT_SOURCE, Alert

SECRET_MAX_AGE = 300  # seconds; a replaced or rotated token is picked up within this long
_secret_cache: dict[str, tuple[float, dict]] = {}


def _secret(arn: str) -> dict:
    hit = _secret_cache.get(arn)
    if hit and time.monotonic() - hit[0] < SECRET_MAX_AGE:
        return hit[1]
    value = json.loads(boto3.client("secretsmanager").get_secret_value(SecretId=arn)["SecretString"])
    _secret_cache[arn] = (time.monotonic(), value)
    return value


def secrets() -> dict:
    """{"webhook_token": ..., "github_token": ...} from Secrets Manager."""
    return _secret(os.environ["SECRET_ARN"])


def operator_secret() -> dict:
    """Tokens for the maintenance API, kept apart from the Alertmanager webhook token."""
    return _secret(os.environ["OPERATOR_SECRET_ARN"])


secrets.cache_clear = _secret_cache.clear  # same reset hook as the functools caches, for tests


@cache
def table():
    return boto3.resource("dynamodb").Table(os.environ["TABLE_NAME"])


@cache
def events_client():
    return boto3.client("events")


def publish(alerts: list[Alert]) -> None:
    """Put alerts on the event bus, 10 per call (the PutEvents limit)."""
    for i in range(0, len(alerts), 10):
        batch = alerts[i : i + 10]
        resp = events_client().put_events(
            Entries=[
                {
                    "Source": EVENT_SOURCE,
                    "DetailType": EVENT_DETAIL_TYPE,
                    "Detail": json.dumps(a.to_detail()),
                    "EventBusName": os.environ["EVENT_BUS_NAME"],
                }
                for a in batch
            ]
        )
        if resp.get("FailedEntryCount"):
            raise RuntimeError(f"failed to publish {resp['FailedEntryCount']} events: {resp['Entries']}")
