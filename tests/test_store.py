"""MemoryStore and DynamoStore must behave the same: tests and replay use one, Lambda the other."""

from datetime import UTC, datetime

import pytest

from alarm_to_ticket.store import Conflict, DynamoStore, MemoryStore, Record, Suppression

T0 = datetime(2026, 12, 5, 10, 0, tzinfo=UTC)


@pytest.fixture(params=["memory", "dynamo"])
def store(request):
    if request.param == "memory":
        return MemoryStore()
    return DynamoStore(request.getfixturevalue("table"))


def rec(fp="a", **kw) -> Record:
    return Record(
        fp, "DeviceDown", {"node": "fw"}, "pending", "2026-12-05T10:00:00+00:00", "2026-12-05T10:00:00+00:00", **kw
    )


def test_create_is_exclusive(store):
    assert store.create(rec()) is True
    assert store.create(rec()) is False
    assert store.get("a").version == 1


def test_save_is_versioned(store):
    store.create(rec())
    first, second = store.get("a"), store.get("a")
    first.state = "open"
    store.save(first)
    assert first.version == 2
    second.state = "suppressed"
    with pytest.raises(Conflict):
        store.save(second)  # stale read
    assert store.get("a").state == "open"


def test_save_of_deleted_record_conflicts(store):
    store.create(rec())
    r = store.get("a")
    store.delete("a")
    with pytest.raises(Conflict):
        store.save(r)


def test_round_trip_and_active(store):
    store.create(rec("b", issue=7))
    store.create(rec("a"))
    got = store.get("b")
    assert (got.issue, got.labels, got.node) == (7, {"node": "fw"}, "fw")
    assert [r.fingerprint for r in store.active()] == ["a", "b"]
    store.delete("a")
    assert [r.fingerprint for r in store.active()] == ["b"]
    assert store.get("missing") is None


def test_suppressions(store):
    s = Suppression("w1", "2026-12-05T10:00:00+00:00", "2026-12-05T11:00:00+00:00", "reboot", covered=["fw"])
    store.put_suppression(s)
    assert store.suppressions() == [s]
    assert store.delete_suppression("w1") is True
    assert store.delete_suppression("w1") is False
    assert store.suppressions() == []


@pytest.mark.parametrize(
    ("window", "labels", "expected"),
    [
        ({"covered": ["fw"]}, {"node": "fw"}, True),
        ({"covered": ["fw"]}, {"node": "core"}, False),
        ({"covered": ["fw"]}, {}, False),
        ({"match": {"team": "obs"}}, {"team": "obs", "node": "x"}, True),
        ({"match": {"team": "obs"}}, {"team": "net"}, False),
        ({"match": {"team": "obs"}, "covered": ["fw"]}, {"team": "obs", "node": "core"}, False),
        ({"match": {"team": "obs"}, "covered": ["fw"]}, {"team": "obs", "node": "fw"}, True),
        ({}, {"node": "fw"}, False),  # an unscoped window matches nothing
    ],
)
def test_suppression_matching(window, labels, expected):
    s = Suppression("w", "2026-12-05T10:00:00+00:00", "2026-12-05T11:00:00+00:00", "r", **window)
    assert s.matches(labels) is expected


def test_suppression_active_is_half_open():
    s = Suppression("w", "2026-12-05T10:00:00+00:00", "2026-12-05T11:00:00+00:00", "r")
    assert s.active(T0)
    assert not s.active(T0.replace(hour=11))
    assert not s.active(T0.replace(hour=9, minute=59))
