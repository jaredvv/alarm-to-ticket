"""Exact contracts of the Lambda handlers and their AWS wiring: responses, logs, env vars, events, secrets."""

from __future__ import annotations

import base64
import json
import logging
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from alarm_to_ticket import aws, ingest, runtime, ticketer
from alarm_to_ticket.alerts import Alert
from alarm_to_ticket.engine import Outcome, Settings
from alarm_to_ticket.store import Conflict, DynamoStore
from conftest import WEBHOOK_TOKEN, alertmanager_payload, am_alert

JSON = {"content-type": "application/json"}


def request(body, token=WEBHOOK_TOKEN, b64=False):
    raw = json.dumps(body) if not isinstance(body, str) else body
    return {
        "headers": {"Authorization": f"Bearer {token}"} if token else {},
        "body": base64.b64encode(raw.encode()).decode() if b64 else raw,
        "isBase64Encoded": b64,
    }


def root_messages(caplog) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.name == "root"]


def linux_env(monkeypatch, module, **env):
    """Lambda runs on Linux, where env var names are case-sensitive (unlike os.environ on Windows)."""
    monkeypatch.setattr(module, "os", SimpleNamespace(environ=dict(env)))


# --- ingest -------------------------------------------------------------------------------------------


def test_bearer_without_a_header_is_empty():
    assert ingest.bearer({}) == ""
    assert ingest.bearer({"authorization": None}) == ""
    assert ingest.bearer({"authorization": "Bearer  abc "}) == "abc"


def test_ingest_responses_are_exact(cloud, table, caplog):
    caplog.set_level(logging.INFO)
    assert ingest.handler(request(alertmanager_payload(am_alert()), token="nope")) == {
        "statusCode": 401,
        "headers": JSON,
        "body": '{"error": "unauthorized"}',
    }
    assert ingest.handler(request({"nope": 1})) == {
        "statusCode": 400,
        "headers": JSON,
        "body": json.dumps({"error": "expected an Alertmanager webhook body with an 'alerts' list"}),
    }
    empty = {"statusCode": 400, "headers": JSON, "body": '{"error": "Expecting value: line 1 column 1 (char 0)"}'}
    auth = {"Authorization": f"Bearer {WEBHOOK_TOKEN}"}
    assert ingest.handler({"headers": auth}) == empty
    # A missing base64 body decodes to an empty string, not to garbage.
    assert ingest.handler({"headers": auth, "isBase64Encoded": True}) == empty
    assert cloud == []

    before = datetime.now(UTC).replace(microsecond=0)
    payload = alertmanager_payload(am_alert("Watchdog"), am_alert(fingerprint="a"), am_alert(fingerprint="b"))
    assert ingest.handler(request(payload)) == {
        "statusCode": 202,
        "headers": JSON,
        "body": '{"forwarded": 2, "heartbeats": 1}',
    }
    assert [e["fingerprint"] for e in cloud] == ["a", "b"]
    (hb,) = DynamoStore(table).heartbeats()
    assert hb["pk"] == "heartbeat#default"  # a Watchdog without an env label
    seen = datetime.fromisoformat(hb["last_seen"])
    assert hb["last_seen"].endswith("+00:00") and before <= seen <= datetime.now(UTC)
    assert "received 3 alerts: 2 forwarded, 1 heartbeats" in root_messages(caplog)


def test_undecodable_bodies_are_a_400(cloud):
    auth = {"Authorization": f"Bearer {WEBHOOK_TOKEN}"}
    bad = {"statusCode": 400, "headers": JSON, "body": '{"error": "body is not valid base64-encoded UTF-8"}'}
    assert ingest.handler({"headers": auth, "isBase64Encoded": True, "body": "e30"}) == bad  # bad padding
    not_utf8 = base64.b64encode(b"\xff\xfe{}").decode()
    assert ingest.handler({"headers": auth, "isBase64Encoded": True, "body": not_utf8}) == bad
    # Without the flag the same text is taken literally (and isn't JSON).
    assert ingest.handler({"headers": auth, "body": "e30="})["statusCode"] == 400
    assert ingest.handler({"headers": auth, "isBase64Encoded": True, "body": "e30="}) == {
        "statusCode": 400,
        "headers": JSON,
        "body": json.dumps({"error": "expected an Alertmanager webhook body with an 'alerts' list"}),
    }
    assert cloud == []


def test_malformed_alerts_are_a_400(cloud):
    for raw in (["x"], [{"status": "firing", "labels": ["alertname"]}]):
        resp = ingest.handler(request({"alerts": raw}))
        assert resp["statusCode"] == 400 and "must be objects" in json.loads(resp["body"])["error"]
    assert cloud == []


def test_resolved_watchdog_is_not_a_heartbeat(cloud, table, caplog):
    caplog.set_level(logging.INFO)
    payload = alertmanager_payload(am_alert("Watchdog", status="resolved", env="lab"), am_alert(fingerprint="a"))
    assert json.loads(ingest.handler(request(payload))["body"]) == {"forwarded": 1, "heartbeats": 0}
    assert [e["fingerprint"] for e in cloud] == ["a"]  # still not forwarded as an alert
    assert DynamoStore(table).heartbeats() == []
    assert "received 2 alerts: 1 forwarded, 0 heartbeats" in root_messages(caplog)


# --- ticketer -----------------------------------------------------------------------------------------


def event() -> dict:
    return {"detail": Alert("fp1", "firing", "BgpSessionDown", {"alertname": "BgpSessionDown"}, {}).to_detail()}


class FakeEngine:
    def __init__(self, conflicts=0, outcomes=()):
        self.conflicts, self.outcomes, self.calls = conflicts, list(outcomes), 0

    def on_alert(self, alert, now):
        self.calls += 1
        if self.calls <= self.conflicts:
            raise Conflict(alert.fingerprint)
        return Outcome("opened", alert.fingerprint, 7)

    def sweep(self, now):
        return self.outcomes


@pytest.fixture
def sleeps(monkeypatch):
    slept = []
    monkeypatch.setattr(ticketer, "time", SimpleNamespace(sleep=slept.append))
    return slept


def test_conflicts_back_off_then_give_up_after_five_attempts(monkeypatch, sleeps):
    engine = FakeEngine(conflicts=99)
    monkeypatch.setattr(ticketer.runtime, "engine", lambda: engine)
    with pytest.raises(Conflict):
        ticketer.handler(event())
    assert engine.calls == 5
    assert sleeps == pytest.approx([0.2, 0.4, 0.6, 0.8])


def test_last_attempt_may_succeed_and_is_logged(monkeypatch, sleeps, caplog):
    caplog.set_level(logging.INFO)
    engine = FakeEngine(conflicts=4)
    monkeypatch.setattr(ticketer.runtime, "engine", lambda: engine)
    assert ticketer.handler(event()) == "opened #7 fp1"
    assert engine.calls == 5 and sleeps == pytest.approx([0.2, 0.4, 0.6, 0.8])
    assert root_messages(caplog) == ["firing BgpSessionDown: opened #7 fp1"]


def test_sweep_logs_every_outcome_and_lists_every_error(monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    outcomes = [Outcome("closed", "a", 1), Outcome("error", "b", 2, "ConnectionError: 502"), Outcome("error", "c")]
    monkeypatch.setattr(ticketer.runtime, "engine", lambda: FakeEngine(outcomes=outcomes))
    with pytest.raises(ticketer.SweepErrors) as err:
        ticketer.sweep_handler()
    assert str(err.value) == "2 record(s) failed: error #2 b ConnectionError: 502; error c"
    assert root_messages(caplog) == ["sweep: closed #1 a", "sweep: error #2 b ConnectionError: 502", "sweep: error c"]


# --- runtime ------------------------------------------------------------------------------------------


def test_settings_defaults(monkeypatch):
    linux_env(monkeypatch, runtime)
    assert runtime.settings() == Settings(
        open_hold=timedelta(seconds=120),
        close_hold=timedelta(seconds=300),
        flap_threshold=3,
        sweep_budget=timedelta(seconds=45),
    )


def test_settings_read_exact_env_names(monkeypatch):
    linux_env(
        monkeypatch,
        runtime,
        OPEN_HOLD_SECONDS="30",
        CLOSE_HOLD_SECONDS="90",
        FLAP_THRESHOLD="5",
        SWEEP_BUDGET_SECONDS="20",
    )
    assert runtime.settings() == Settings(timedelta(seconds=30), timedelta(seconds=90), 5, timedelta(seconds=20))


# --- aws ----------------------------------------------------------------------------------------------


class FakeSecretsManager:
    def __init__(self):
        self.values, self.reads = {}, []

    def get_secret_value(self, SecretId):
        self.reads.append(SecretId)
        return {"SecretString": json.dumps(self.values[SecretId])}


def test_secrets_are_cached_for_exactly_max_age(monkeypatch):
    sm = FakeSecretsManager()
    sm.values = {"arn:tokens": {"webhook_token": "v1"}, "arn:ops": {"token": "op"}}
    clock = [1000.0]
    monkeypatch.setattr(aws, "boto3", SimpleNamespace(client=lambda name: {"secretsmanager": sm}[name]))
    monkeypatch.setattr(aws, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    linux_env(monkeypatch, aws, SECRET_ARN="arn:tokens", OPERATOR_SECRET_ARN="arn:ops")

    assert aws.secrets() == {"webhook_token": "v1"}
    sm.values["arn:tokens"] = {"webhook_token": "v2"}  # rotated
    clock[0] = 1000.0 + aws.SECRET_MAX_AGE - 0.5
    assert aws.secrets() == {"webhook_token": "v1"}
    assert sm.reads == ["arn:tokens"]
    clock[0] = 1000.0 + aws.SECRET_MAX_AGE
    assert aws.secrets() == {"webhook_token": "v2"}
    assert sm.reads == ["arn:tokens", "arn:tokens"]

    assert aws.operator_secret() == {"token": "op"}
    assert sm.reads[-1] == "arn:ops"


class FakeEvents:
    def __init__(self, response=None):
        self.batches, self.response = [], response or {"FailedEntryCount": 0, "Entries": []}

    def put_events(self, Entries):
        self.batches.append(Entries)
        return self.response


def alerts(n: int) -> list[Alert]:
    return [Alert(f"fp{i}", "firing", "DeviceDown", {"alertname": "DeviceDown"}, {}) for i in range(n)]


def test_publish_sends_batches_of_ten_to_the_named_bus(monkeypatch):
    events = FakeEvents()
    monkeypatch.setattr(aws, "events_client", lambda: events)
    linux_env(monkeypatch, aws, EVENT_BUS_NAME="alarms")
    sent = alerts(23)
    aws.publish(sent)
    assert [len(b) for b in events.batches] == [10, 10, 3]
    assert [e for b in events.batches for e in b] == [
        {
            "Source": "alarm-to-ticket",
            "DetailType": "Alert",
            "Detail": json.dumps(a.to_detail()),
            "EventBusName": "alarms",
        }
        for a in sent
    ]
    aws.publish([])
    assert len(events.batches) == 3


def test_publish_raises_on_failed_entries(monkeypatch):
    entries = [{"EventId": "e1"}, {"ErrorCode": "ThrottlingException"}]
    monkeypatch.setattr(aws, "events_client", lambda: FakeEvents({"FailedEntryCount": 1, "Entries": entries}))
    linux_env(monkeypatch, aws, EVENT_BUS_NAME="alarms")
    with pytest.raises(RuntimeError) as err:
        aws.publish(alerts(2))
    assert str(err.value) == f"failed to publish 1 events: {entries}"
