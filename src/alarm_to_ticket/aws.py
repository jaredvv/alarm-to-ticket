"""AWS clients and settings, created once per Lambda container."""

from __future__ import annotations

import json
import os
from functools import cache

import boto3

from .alerts import EVENT_DETAIL_TYPE, EVENT_SOURCE, Alert


@cache
def secrets() -> dict:
    """{"webhook_token": ..., "github_token": ...} from Secrets Manager."""
    value = boto3.client("secretsmanager").get_secret_value(SecretId=os.environ["SECRET_ARN"])
    return json.loads(value["SecretString"])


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
