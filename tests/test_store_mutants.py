"""Exact DynamoDB items, TTLs, scan pagination and read consistency (mutation-testing survivors)."""

import json
from datetime import UTC, datetime, timedelta

import pytest

from alarm_to_ticket.store import DynamoStore, MemoryStore, Record, Suppression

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


def epoch(dt: datetime) -> int:
    return int(dt.timestamp())


class SpyTable:
    """Wraps the moto table and records the kwargs of each get_item call."""

    def __init__(self, table):
        self._table = table
        self.get_calls: list[dict] = []

    def get_item(self, **kwargs):
        self.get_calls.append(kwargs)
        return self._table.get_item(**kwargs)

    def __getattr__(self, name):
        return getattr(self._table, name)


class PagedTable:
    """A table whose scan returns fixed pages, linked by LastEvaluatedKey."""

    def __init__(self, pages: list[list[dict]]):
        self.pages = pages
        self.scans: list[dict] = []

    def scan(self, **kwargs):
        self.scans.append(kwargs)
        # Fail fast rather than loop forever if pagination stops advancing.
        assert len(self.scans) <= len(self.pages), "scan did not follow LastEvaluatedKey"
        assert set(kwargs) <= {"FilterExpression", "ExpressionAttributeValues", "ExclusiveStartKey"}
        index = 0 if "ExclusiveStartKey" not in kwargs else kwargs["ExclusiveStartKey"]["page"]
        page = {"Items": self.pages[index]}
        if index + 1 < len(self.pages):
            page["LastEvaluatedKey"] = {"page": index + 1}
        return page


@pytest.mark.parametrize(
    ("first", "then", "kept"),
    [
        ("2026-12-05T10:00:00Z", "2026-12-05T09:00:00Z", "2026-12-05T10:00:00Z"),  # never back
        ("2026-12-05T09:00:00Z", "2026-12-05T10:00:00Z", "2026-12-05T10:00:00Z"),  # forward
        ("2026-12-05T10:00:00.000002Z", "2026-12-05T10:00:00.000001Z", "2026-12-05T10:00:00.000002Z"),
        ("2026-12-05T10:00:00.000001Z", "2026-12-05T10:00:00.000002Z", "2026-12-05T10:00:00.000002Z"),
        ("2026-12-05T11:00:00+01:00", "2026-12-05T10:00:00.5Z", "2026-12-05T10:00:00.5Z"),  # by instant, not text
        ("2026-12-05T10:00:00Z", "2026-12-05T10:00:00+00:00", "2026-12-05T10:00:00+00:00"),  # same instant
        ("2026-12-05T10:00:00Z", "yesterday", "2026-12-05T10:00:00Z"),  # unparseable is never written
    ],
)
def test_tombstones_only_move_forward(store, first, then, kept):
    store.put_tombstone("a", first, T0)
    store.put_tombstone("a", then, T0)
    assert store.tombstone("a") == kept


def test_unparseable_tombstone_is_not_written(store):
    store.put_tombstone("a", "yesterday", T0)
    assert store.tombstone("a") is None


def test_create_sets_version_one_on_the_callers_record(store):
    r = rec()
    assert store.create(r) is True
    assert r.version == 1


def test_active_carries_versions(store):
    store.create(rec("a"))
    store.create(rec("b"))
    b = store.get("b")
    store.save(b)
    assert [(r.fingerprint, r.version) for r in store.active()] == [("a", 1), ("b", 2)]


def test_memory_get_returns_a_labels_copy():
    store = MemoryStore()
    store.create(rec())
    store.get("a").labels["node"] = "mutated by a reader"
    assert store.get("a").labels == {"node": "fw"}


def test_record_to_json_is_sorted_and_round_trips():
    r = rec(issue=7, severity=2, summary="s", version=3)
    raw = r.to_json()
    assert list(json.loads(raw)) == sorted(json.loads(raw))
    assert raw.startswith('{"alertname": "DeviceDown", "fingerprint": "a", "first_seen": ')
    assert Record.from_json(raw) == r


def test_dynamo_create_writes_exact_item(table):
    r = rec()
    DynamoStore(table).create(r)
    item = table.get_item(Key={"pk": "alert#a"})["Item"]
    assert item == {
        "pk": "alert#a",
        "doc": rec(version=0).to_json(),
        "version": 1,
        "expires_at": epoch(T0 + timedelta(days=30)),
    }


def test_dynamo_tombstone_item_expires_a_day_after_now(table):
    DynamoStore(table).put_tombstone("a", "2026-12-05T09:00:00.000250Z", T0)
    assert table.get_item(Key={"pk": "tombstone#a"})["Item"] == {
        "pk": "tombstone#a",
        "starts_at": "2026-12-05T09:00:00.000250Z",
        "starts_us": epoch(datetime(2026, 12, 5, 9, 0, tzinfo=UTC)) * 1_000_000 + 250,
        "expires_at": epoch(T0 + timedelta(days=1)),
    }


def test_dynamo_tombstone_rewrite_of_the_same_episode_extends_its_expiry(table):
    store = DynamoStore(table)
    store.put_tombstone("a", "2026-12-05T09:00:00Z", T0)
    store.put_tombstone("a", "2026-12-05T09:00:00+00:00", T0 + timedelta(hours=5))
    item = table.get_item(Key={"pk": "tombstone#a"})["Item"]
    assert (item["starts_at"], item["expires_at"]) == ("2026-12-05T09:00:00+00:00", epoch(T0 + timedelta(hours=29)))


def test_dynamo_tombstone_from_before_ordering_is_replaced(table):
    """Tombstones written before starts_us existed must not block newer ones."""
    table.put_item(Item={"pk": "tombstone#a", "starts_at": "2026-12-05T11:00:00Z", "expires_at": 1})
    DynamoStore(table).put_tombstone("a", "2026-12-05T09:00:00Z", T0)
    assert DynamoStore(table).tombstone("a") == "2026-12-05T09:00:00Z"


def test_dynamo_tombstone_errors_other_than_the_condition_propagate():
    from botocore.exceptions import ClientError

    class Throttled:
        def put_item(self, **kwargs):
            raise ClientError({"Error": {"Code": "ProvisionedThroughputExceededException"}}, "PutItem")

    with pytest.raises(ClientError):
        DynamoStore(Throttled()).put_tombstone("a", "2026-12-05T09:00:00Z", T0)


def test_dynamo_suppression_item_expires_a_week_after_it_ends(table):
    s = Suppression("w1", "2026-12-05T10:00:00+00:00", "2026-12-05T11:00:00+00:00", "reboot", covered=["fw"])
    DynamoStore(table).put_suppression(s)
    item = table.get_item(Key={"pk": "suppress#w1"})["Item"]
    assert item["expires_at"] == epoch(datetime(2026, 12, 12, 11, 0, tzinfo=UTC))
    assert Suppression(**json.loads(item["doc"])) == s


def test_dynamo_reads_are_strongly_consistent(table):
    """Versioned writes depend on reading the latest version, so reads must be consistent."""
    spy = SpyTable(table)
    store = DynamoStore(spy)
    store.create(rec())
    store.put_tombstone("a", "2026-12-05T09:00:00Z", T0)
    store.get("a")
    store.tombstone("a")
    assert spy.get_calls == [
        {"Key": {"pk": "alert#a"}, "ConsistentRead": True},
        {"Key": {"pk": "tombstone#a"}, "ConsistentRead": True},
    ]


def test_scan_follows_every_page():
    docs = [rec(fp) for fp in "cab"]
    pages = [
        [{"pk": "alert#c", "doc": docs[0].to_json(), "version": 3}],
        [],
        [
            {"pk": "alert#a", "doc": docs[1].to_json(), "version": 1},
            {"pk": "alert#b", "doc": docs[2].to_json(), "version": 2},
        ],
    ]
    table = PagedTable(pages)
    assert [(r.fingerprint, r.version) for r in DynamoStore(table).active()] == [("a", 1), ("b", 2), ("c", 3)]
    base = {"FilterExpression": "begins_with(pk, :p)", "ExpressionAttributeValues": {":p": "alert#"}}
    assert table.scans == [base, {**base, "ExclusiveStartKey": {"page": 1}}, {**base, "ExclusiveStartKey": {"page": 2}}]


def test_heartbeats_scan_all_pages():
    table = PagedTable([[{"pk": "heartbeat#x"}], [{"pk": "heartbeat#y"}]])
    assert DynamoStore(table).heartbeats() == [{"pk": "heartbeat#x"}, {"pk": "heartbeat#y"}]
    assert table.scans[0]["ExpressionAttributeValues"] == {":p": "heartbeat#"}
