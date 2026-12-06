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
    with pytest.raises(Conflict, match="^a$"):
        store.save(second)  # stale read
    assert store.get("a").state == "open"


def test_save_of_deleted_record_conflicts(store):
    store.create(rec())
    r = store.get("a")
    store.delete(store.get("a"))
    with pytest.raises(Conflict, match="^a$"):
        store.save(r)


def test_delete_is_versioned(store):
    store.create(rec())
    stale = store.get("a")
    fresh = store.get("a")
    fresh.state = "open"
    store.save(fresh)
    with pytest.raises(Conflict, match="^a$"):
        store.delete(stale)  # someone changed it since we read it
    assert store.get("a").state == "open"
    store.delete(fresh)
    assert store.get("a") is None
    with pytest.raises(Conflict, match="^a$"):
        store.delete(fresh)  # already gone


def test_tombstones(store):
    assert store.tombstone("a") is None
    store.put_tombstone("a", "2026-12-05T10:00:00Z", T0)
    assert store.tombstone("a") == "2026-12-05T10:00:00Z"
    assert store.active() == []  # tombstones are not alerts


def test_round_trip_and_active(store):
    store.create(rec("b", issue=7))
    store.create(rec("a"))
    got = store.get("b")
    assert (got.issue, got.labels, got.node) == (7, {"node": "fw"}, "fw")
    assert [r.fingerprint for r in store.active()] == ["a", "b"]
    store.delete(store.get("a"))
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


def test_dynamo_expiry_follows_last_seen(table):
    """A long-lived alert must not be expired out from under its open ticket."""
    store = DynamoStore(table)
    store.create(rec())
    r = store.get("a")
    r.last_seen = "2026-03-01T00:00:00+00:00"  # still firing months later
    store.save(r)
    item = table.get_item(Key={"pk": "alert#a"})["Item"]
    assert datetime.fromtimestamp(int(item["expires_at"]), UTC) == datetime(2026, 3, 31, tzinfo=UTC)


def test_parse_ts_handles_alertmanager_formats():
    from alarm_to_ticket.store import parse_ts

    assert parse_ts("2026-12-05T10:00:00.123456789Z") == datetime(2026, 12, 5, 10, 0, 0, 123456, tzinfo=UTC)
    assert parse_ts("2026-12-05T10:00:00Z") == parse_ts("2026-12-05T10:00:00+00:00")


def test_saved_labels_are_a_copy(store):
    store.create(rec())
    r = store.get("a")
    r.state = "open"
    store.save(r)
    r.labels["node"] = "changed after save"
    assert store.get("a").labels == {"node": "fw"}
