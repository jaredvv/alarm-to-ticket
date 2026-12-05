from __future__ import annotations

import json

import boto3
import pytest
from moto import mock_aws

from alarm_to_ticket import aws

WEBHOOK_TOKEN = "test-webhook-token"
OPERATOR_TOKEN = "test-operator-token"


@pytest.fixture(autouse=True)
def env(monkeypatch):
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("TABLE_NAME", "state")
    monkeypatch.setenv("EVENT_BUS_NAME", "alarms")
    monkeypatch.setenv("GITHUB_REPO", "example/alerts")
    for fn in (aws.secrets, aws.table, aws.events_client):
        fn.cache_clear()


@pytest.fixture
def cloud(monkeypatch):
    """Moto-backed table, secret and event bus. Yields a list that captures published events."""
    with mock_aws():
        ddb = boto3.resource("dynamodb")
        ddb.create_table(
            TableName="state",
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
        secret = boto3.client("secretsmanager").create_secret(
            Name="tokens", SecretString=json.dumps({"webhook_token": WEBHOOK_TOKEN, "github_token": "gh"})
        )
        monkeypatch.setenv("SECRET_ARN", secret["ARN"])
        operators = boto3.client("secretsmanager").create_secret(
            Name="operators",
            SecretString=json.dumps({"name": "oncall", "token": OPERATOR_TOKEN, "operators": {"alice": "alice-token"}}),
        )
        monkeypatch.setenv("OPERATOR_SECRET_ARN", operators["ARN"])
        boto3.client("events").create_event_bus(Name="alarms")

        published = []
        real_put = aws.events_client().put_events

        def capture(Entries):
            published.extend(json.loads(e["Detail"]) for e in Entries)
            return real_put(Entries=Entries)

        monkeypatch.setattr(aws.events_client(), "put_events", capture)
        yield published


@pytest.fixture
def table(cloud):
    return aws.table()


class FakeTickets:
    def __init__(self, fail_open: bool = False):
        self.issues: dict[int, dict] = {}
        self.fail_open = fail_open

    def open(self, title, body, labels, assignees):
        if self.fail_open:
            raise ConnectionError("GitHub unavailable")
        number = len(self.issues) + 1
        self.issues[number] = {"title": title, "body": body, "labels": labels, "comments": [], "state": "open"}
        return number

    def comment(self, number, body):
        self.issues[number]["comments"].append(body)

    def add_labels(self, number, labels):
        self.issues[number]["labels"] += labels

    def close(self, number):
        self.issues[number]["state"] = "closed"


@pytest.fixture
def tickets():
    return FakeTickets()


def alertmanager_payload(*alerts: dict) -> dict:
    return {"version": "4", "status": "firing", "receiver": "tickets", "alerts": list(alerts)}


def am_alert(name="BgpSessionDown", status="firing", fingerprint="fp1", **labels) -> dict:
    return {
        "status": status,
        "labels": {"alertname": name, "severity": "critical", "team": "network", **labels},
        "annotations": {"summary": f"{name} on leaf1"},
        "startsAt": "2026-12-05T10:00:00Z",
        "endsAt": "2026-12-05T10:05:00Z" if status == "resolved" else "0001-01-01T00:00:00Z",
        "generatorURL": "http://prometheus/graph",
        "fingerprint": fingerprint,
    }
