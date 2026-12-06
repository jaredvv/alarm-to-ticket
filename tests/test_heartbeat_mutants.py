"""Exact-behaviour tests for the heartbeat check: the alert it raises, its boundary and its state."""

import logging
from datetime import UTC, datetime, timedelta

from alarm_to_ticket import heartbeat
from alarm_to_ticket.alerts import Alert, fingerprint
from alarm_to_ticket.store import DynamoStore

T0 = datetime(2026, 12, 5, 10, 0, tzinfo=UTC)
LIMIT = timedelta(minutes=10)
LABELS = {"alertname": "MonitoringHeartbeatMissing", "env": "lab", "severity": "critical", "team": "observability"}


def expected(status: str, last_seen: str) -> Alert:
    return Alert(
        fingerprint=fingerprint(LABELS),
        status=status,
        alertname="MonitoringHeartbeatMissing",
        labels=LABELS,
        annotations={
            "summary": "No heartbeat from the 'lab' monitoring pipeline",
            "description": f"Last Watchdog alert received at {last_seen}. "
            "Alerts from this environment are not reaching us.",
        },
        starts_at=last_seen,
        source="heartbeat-check",
    )


def test_heartbeat_alert_is_complete():
    alert = heartbeat.heartbeat_alert("lab", "firing", "2026-12-05T10:00:00+00:00")
    assert alert == expected("firing", "2026-12-05T10:00:00+00:00")
    assert alert.fingerprint == fingerprint(dict(sorted(LABELS.items())))
    assert alert.ends_at is None and alert.generator_url is None


def test_silence_of_exactly_the_limit_is_not_missing(table):
    store = DynamoStore(table)
    store.record_heartbeat("lab", T0)
    assert heartbeat.check(store, T0 + LIMIT, LIMIT) == []
    assert heartbeat.check(store, T0 + LIMIT + timedelta(seconds=1), LIMIT) == [
        expected("firing", "2026-12-05T10:00:00+00:00")
    ]


def test_fire_and_resolve_carry_last_seen_and_reset_the_flag(table):
    store = DynamoStore(table)
    store.record_heartbeat("lab", T0)
    assert heartbeat.check(store, T0 + timedelta(minutes=11), LIMIT) == [
        expected("firing", "2026-12-05T10:00:00+00:00")
    ]
    assert [hb["missing"] for hb in store.heartbeats()] == [True]

    store.record_heartbeat("lab", T0 + timedelta(minutes=20))
    assert heartbeat.check(store, T0 + timedelta(minutes=21), LIMIT) == [
        expected("resolved", "2026-12-05T10:20:00+00:00")
    ]
    assert [hb["missing"] for hb in store.heartbeats()] == [False]

    # Silent again: fires a fresh alert because the flag was cleared.
    assert heartbeat.check(store, T0 + timedelta(minutes=31), LIMIT) == [
        expected("firing", "2026-12-05T10:20:00+00:00")
    ]


def test_max_silence_reads_its_env_var(monkeypatch):
    monkeypatch.delenv("MAX_SILENCE_MINUTES", raising=False)
    assert heartbeat.max_silence() == timedelta(minutes=10)
    monkeypatch.setenv("MAX_SILENCE_MINUTES", "3")
    assert heartbeat.max_silence() == timedelta(minutes=3)


def test_handler_logs_each_change(cloud, table, caplog):
    DynamoStore(table).record_heartbeat("lab", datetime.now(UTC) - timedelta(hours=1))
    with caplog.at_level(logging.INFO):
        assert heartbeat.handler() == 1
    assert [r.getMessage() for r in caplog.records if r.getMessage().startswith("heartbeat")] == [
        "heartbeat lab firing"
    ]
