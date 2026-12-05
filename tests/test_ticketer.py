from datetime import UTC, datetime

import pytest

from alarm_to_ticket.alerts import from_alertmanager
from alarm_to_ticket.routing import Router
from alarm_to_ticket.store import AlertStore
from alarm_to_ticket.ticketer import RetryLater, process
from conftest import FakeTickets, am_alert

NOW = datetime(2026, 12, 5, 10, 0, tzinfo=UTC)


def alert(**kw):
    (a,) = from_alertmanager({"alerts": [am_alert(**kw)]})
    return a


@pytest.fixture
def store(table):
    return AlertStore(table)


@pytest.fixture
def router():
    return Router.from_file()


def test_firing_opens_a_routed_ticket(store, tickets, router):
    assert process(alert(), store, tickets, router, NOW) == "opened #1"
    issue = tickets.issues[1]
    assert issue["title"] == "[CRITICAL] BgpSessionDown on leaf1"
    assert issue["labels"] == ["alert", "team:network", "sev1"]
    assert "<!-- fingerprint: fp1 -->" in issue["body"]
    assert store.get("fp1")["state"] == "open"


def test_repeat_notifications_are_deduplicated(store, tickets, router):
    process(alert(), store, tickets, router, NOW)
    assert process(alert(), store, tickets, router, NOW) == "deduplicated"
    assert process(alert(), store, tickets, router, NOW) == "deduplicated"
    assert len(tickets.issues) == 1
    assert store.get("fp1")["occurrences"] == 3


def test_resolved_comments_closes_and_forgets(store, tickets, router):
    process(alert(), store, tickets, router, NOW)
    assert process(alert(status="resolved"), store, tickets, router, NOW) == "closed #1"
    assert tickets.issues[1]["state"] == "closed"
    assert "2026-12-05T10:05:00Z" in tickets.issues[1]["comments"][0]
    assert store.get("fp1") is None


def test_refiring_after_resolve_opens_a_new_ticket(store, tickets, router):
    process(alert(), store, tickets, router, NOW)
    process(alert(status="resolved"), store, tickets, router, NOW)
    assert process(alert(), store, tickets, router, NOW) == "opened #2"


def test_resolved_without_ticket_is_ignored(store, tickets, router):
    assert process(alert(status="resolved"), store, tickets, router, NOW).startswith("ignored")
    assert tickets.issues == {}


def test_resolve_racing_the_open_is_retried(store, tickets, router):
    store.claim("fp1", "BgpSessionDown", NOW)  # firing event mid-flight
    with pytest.raises(RetryLater):
        process(alert(status="resolved"), store, tickets, router, NOW)


def test_ticket_system_failure_releases_the_claim_for_retry(store, router):
    with pytest.raises(ConnectionError):
        process(alert(), store, FakeTickets(fail_open=True), router, NOW)
    assert store.get("fp1") is None
    good = FakeTickets()
    assert process(alert(), store, good, router, NOW) == "opened #1"


def test_unknown_team_falls_back_to_triage(store, tickets, router):
    process(alert(team="facilities", severity="minor"), store, tickets, router, NOW)
    assert tickets.issues[1]["labels"] == ["alert", "needs-triage", "sev3"]
