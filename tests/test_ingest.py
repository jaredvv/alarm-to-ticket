import base64
import json

from alarm_to_ticket import ingest
from alarm_to_ticket.store import DynamoStore
from conftest import WEBHOOK_TOKEN, alertmanager_payload, am_alert


def request(body, token=WEBHOOK_TOKEN, b64=False):
    raw = json.dumps(body) if not isinstance(body, str) else body
    return {
        "headers": {"Authorization": f"Bearer {token}"} if token else {},
        "body": base64.b64encode(raw.encode()).decode() if b64 else raw,
        "isBase64Encoded": b64,
    }


def test_rejects_missing_or_wrong_token(cloud):
    assert ingest.handler(request(alertmanager_payload(am_alert()), token=None))["statusCode"] == 401
    assert ingest.handler(request(alertmanager_payload(am_alert()), token="nope"))["statusCode"] == 401
    assert ingest.handler(request(alertmanager_payload(am_alert()), token="tökén"))["statusCode"] == 401
    assert cloud == []


def test_rejects_malformed_bodies(cloud):
    assert ingest.handler(request("not json"))["statusCode"] == 400
    assert ingest.handler(request({"alerts": [{"labels": {}}]}))["statusCode"] == 400
    assert ingest.handler(request({"nope": 1}))["statusCode"] == 400


def test_forwards_each_alert_to_the_bus(cloud):
    payload = alertmanager_payload(am_alert(fingerprint="a"), am_alert("InterfaceDown", fingerprint="b"))
    resp = ingest.handler(request(payload, b64=True))
    assert resp["statusCode"] == 202
    assert [(e["alertname"], e["fingerprint"], e["status"]) for e in cloud] == [
        ("BgpSessionDown", "a", "firing"),
        ("InterfaceDown", "b", "firing"),
    ]


def test_batches_more_than_ten_alerts(cloud):
    payload = alertmanager_payload(*(am_alert(fingerprint=str(i)) for i in range(23)))
    assert ingest.handler(request(payload))["statusCode"] == 202
    assert len(cloud) == 23


def test_watchdog_is_recorded_not_forwarded(cloud, table):
    payload = alertmanager_payload(am_alert("Watchdog", env="lab"), am_alert(fingerprint="x"))
    body = json.loads(ingest.handler(request(payload))["body"])
    assert body == {"forwarded": 1, "heartbeats": 1}
    assert [e["alertname"] for e in cloud] == ["BgpSessionDown"]
    (hb,) = DynamoStore(table).heartbeats()
    assert hb["pk"] == "heartbeat#lab" and hb["missing"] is False
