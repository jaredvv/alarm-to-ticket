from datetime import UTC, datetime, timedelta

from alarm_to_ticket import heartbeat
from alarm_to_ticket.store import DynamoStore

T0 = datetime(2026, 12, 5, 10, 0, tzinfo=UTC)
LIMIT = timedelta(minutes=10)


def test_fresh_heartbeat_raises_nothing(table):
    store = DynamoStore(table)
    store.record_heartbeat("lab", T0)
    assert heartbeat.check(store, T0 + timedelta(minutes=5), LIMIT) == []


def test_silence_fires_once_then_resolves(table):
    store = DynamoStore(table)
    store.record_heartbeat("lab", T0)

    (fired,) = heartbeat.check(store, T0 + timedelta(minutes=11), LIMIT)
    assert (fired.status, fired.alertname, fired.labels["env"]) == ("firing", "MonitoringHeartbeatMissing", "lab")
    assert heartbeat.check(store, T0 + timedelta(minutes=16), LIMIT) == []  # no repeat while still missing

    store.record_heartbeat("lab", T0 + timedelta(minutes=20))
    (resolved,) = heartbeat.check(store, T0 + timedelta(minutes=21), LIMIT)
    assert resolved.status == "resolved"
    assert resolved.fingerprint == fired.fingerprint  # so the ticketer closes the same issue


def test_handler_publishes_changes(cloud, table, monkeypatch):
    DynamoStore(table).record_heartbeat("lab", datetime.now(UTC) - timedelta(hours=1))
    assert heartbeat.handler() == 1
    assert cloud[0]["alertname"] == "MonitoringHeartbeatMissing"
