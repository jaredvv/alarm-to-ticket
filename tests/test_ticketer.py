"""Lambda entry points wired to DynamoDB (moto), with GitHub faked."""

from datetime import UTC, datetime, timedelta

import pytest

from alarm_to_ticket import runtime, ticketer
from alarm_to_ticket.alerts import Alert
from alarm_to_ticket.store import Conflict, DynamoStore


@pytest.fixture
def wired(cloud, tickets, monkeypatch):
    monkeypatch.setenv("OPEN_HOLD_SECONDS", "0")
    monkeypatch.setenv("TOPOLOGY_FILE", "does-not-exist.yml")
    for fn in (runtime.store, runtime.topology, runtime.engine):
        fn.cache_clear()
    monkeypatch.setattr("alarm_to_ticket.runtime.GitHubIssues", lambda repo, token: tickets)
    yield tickets
    for fn in (runtime.store, runtime.topology, runtime.engine):
        fn.cache_clear()


def event(status: str) -> dict:
    labels = {"alertname": "BgpSessionDown", "severity": "critical", "team": "network"}
    return {"detail": Alert("fp1", status, "BgpSessionDown", labels, {"summary": "BGP down on leaf1"}).to_detail()}


def test_settings_come_from_env(monkeypatch):
    monkeypatch.setenv("OPEN_HOLD_SECONDS", "30")
    monkeypatch.setenv("CLOSE_HOLD_SECONDS", "90")
    monkeypatch.setenv("FLAP_THRESHOLD", "5")
    s = runtime.settings()
    assert (s.open_hold, s.close_hold, s.flap_threshold) == (timedelta(seconds=30), timedelta(seconds=90), 5)


def test_fire_then_resolve_then_sweep_closes(wired):
    assert ticketer.handler(event("firing")).startswith("opened #1")
    assert wired.issues[1]["title"] == "[SEV1] BGP down on leaf1"
    assert "team:network" in wired.issues[1]["labels"]

    assert ticketer.handler(event("resolved")).startswith("resolving #1")
    assert ticketer.sweep_handler() == []  # close hold not over yet

    store = DynamoStore(runtime.store().table)
    rec = store.get("fp1")
    rec.resolved_at = (datetime.now(UTC) - timedelta(minutes=10)).isoformat(timespec="seconds")
    store.save(rec)
    assert ticketer.sweep_handler() == ["closed #1 fp1"]
    assert wired.issues[1]["state"] == "closed"


def test_github_failure_propagates_for_eventbridge_retry(cloud, monkeypatch):
    from conftest import FakeTickets

    monkeypatch.setenv("OPEN_HOLD_SECONDS", "0")
    monkeypatch.setenv("TOPOLOGY_FILE", "does-not-exist.yml")
    for fn in (runtime.store, runtime.topology, runtime.engine):
        fn.cache_clear()
    monkeypatch.setattr("alarm_to_ticket.runtime.GitHubIssues", lambda repo, token: FakeTickets(fail_open=True))
    with pytest.raises(ConnectionError):
        ticketer.handler(event("firing"))
    # The record stays pending, so the retry (or the next sweep) opens the ticket.
    assert DynamoStore(runtime.store().table).get("fp1").state == "pending"
    for fn in (runtime.store, runtime.topology, runtime.engine):
        fn.cache_clear()


def test_conflicts_are_retried_in_process(wired, monkeypatch):
    engine = runtime.engine()
    real = engine.on_alert
    calls = []

    def flaky(alert, now):
        calls.append(1)
        if len(calls) < 3:
            raise Conflict(alert.fingerprint)
        return real(alert, now)

    monkeypatch.setattr(engine, "on_alert", flaky)
    monkeypatch.setattr("alarm_to_ticket.ticketer.time.sleep", lambda s: None)
    assert ticketer.handler(event("firing")).startswith("opened #1")
    assert len(calls) == 3


def test_sweep_errors_fail_the_invocation_after_finishing(wired, monkeypatch):
    from alarm_to_ticket.engine import Outcome

    monkeypatch.setattr(
        runtime.engine(),
        "sweep",
        lambda now: [Outcome("opened", "a", 1), Outcome("error", "b", 2, "ConnectionError: 502")],
    )
    with pytest.raises(ticketer.SweepErrors, match="1 record"):
        ticketer.sweep_handler()
