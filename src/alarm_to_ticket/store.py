"""State for alerts, maintenance windows and heartbeats.

Two implementations of one interface:

* DynamoStore: production. One table; each item is a JSON document plus a
  version number. Every update and delete is conditional on the version it
  read, so two Lambdas racing on the same alert can't overwrite each other: the
  loser gets Conflict and retries against fresh state.
* MemoryStore: the same behaviour in a dict, for the replay harness and tests.

Keys:
    alert#<fingerprint>       Record
    tombstone#<fingerprint>   when the latest resolved episode started (so a late, out-of-order firing is ignored)
    suppress#<id>             Suppression
    heartbeat#<name>          last_seen, missing
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timedelta
from typing import Protocol

from botocore.exceptions import ClientError

# Safety net: counted from last_seen, which every firing notification moves on (Alertmanager re-sends
# a firing alert every repeat_interval), so only abandoned items expire.
RECORD_TTL = timedelta(days=30)
TOMBSTONE_TTL = timedelta(days=1)


class Conflict(Exception):
    """Someone else changed the item since it was read. Retry from fresh state."""


@dataclass
class Record:
    fingerprint: str
    alertname: str
    labels: dict[str, str]
    state: str  # pending | open | folded | suppressed | resolving | closing
    first_seen: str
    last_seen: str
    pending_since: str | None = None
    resolved_at: str | None = None
    issue: int | None = None
    parent: str | None = None  # fingerprint of the record this one is folded into
    parent_issue: int | None = None  # that record's ticket when we folded (it may since have closed and re-fired)
    severity: int | None = None
    occurrences: int = 1
    flaps: int = 0
    summary: str = ""
    starts_at: str | None = None
    generator_url: str | None = None
    version: int = 0

    @property
    def node(self) -> str | None:
        return self.labels.get("node")

    def to_json(self) -> str:
        return json.dumps(asdict(self), sort_keys=True)

    @staticmethod
    def from_json(raw: str) -> Record:
        return Record(**json.loads(raw))


@dataclass
class Suppression:
    id: str
    starts: str
    ends: str
    reason: str
    match: dict[str, str] = field(default_factory=dict)  # alert labels that must all equal
    nodes: list[str] = field(default_factory=list)  # topology nodes named in the request
    covered: list[str] = field(default_factory=list)  # nodes + everything downstream, frozen at creation
    created_by: str = "api"

    def active(self, now: datetime) -> bool:
        return datetime.fromisoformat(self.starts) <= now < datetime.fromisoformat(self.ends)

    def matches(self, labels: dict[str, str]) -> bool:
        if any(labels.get(k) != v for k, v in self.match.items()):
            return False
        if self.covered:
            return labels.get("node") in self.covered
        return bool(self.match)  # a window with no node scope must match on labels


class Store(Protocol):
    def get(self, fingerprint: str) -> Record | None: ...
    def create(self, record: Record) -> bool: ...
    def save(self, record: Record) -> None: ...
    def delete(self, record: Record) -> None: ...  # only if unchanged since read, else Conflict
    def put_tombstone(self, fingerprint: str, starts_at: str, now: datetime) -> None: ...  # never moves back
    def tombstone(self, fingerprint: str) -> str | None: ...
    def active(self) -> list[Record]: ...
    def suppressions(self) -> list[Suppression]: ...
    def put_suppression(self, s: Suppression) -> None: ...
    def delete_suppression(self, sid: str) -> bool: ...


def ts(dt: datetime) -> str:
    return dt.isoformat(timespec="seconds")


def parse_ts(value: str) -> datetime:
    """ISO 8601 as Alertmanager sends it. Python 3.11+ reads the 'Z' suffix and
    nanosecond fractions (truncated to microseconds) natively."""
    return datetime.fromisoformat(value.strip())


def start_micros(starts_at: str) -> int | None:
    """A start time as whole microseconds since the epoch, for ordering tombstones; None if unparseable."""
    try:
        dt = parse_ts(starts_at)
    except ValueError:
        return None
    return int(dt.timestamp()) * 1_000_000 + dt.microsecond


# --------------------------------------------------------------------- memory


class MemoryStore:
    def __init__(self) -> None:
        self.records: dict[str, Record] = {}
        self.windows: dict[str, Suppression] = {}
        self.tombstones: dict[str, str] = {}

    def get(self, fingerprint: str) -> Record | None:
        r = self.records.get(fingerprint)
        return replace(r, labels=dict(r.labels)) if r else None

    def create(self, record: Record) -> bool:
        if record.fingerprint in self.records:
            return False
        self.records[record.fingerprint] = replace(record, version=1)
        record.version = 1
        return True

    def save(self, record: Record) -> None:
        current = self.records.get(record.fingerprint)
        if current is None or current.version != record.version:
            raise Conflict(record.fingerprint)
        record.version += 1
        self.records[record.fingerprint] = replace(record, labels=dict(record.labels))

    def delete(self, record: Record) -> None:
        current = self.records.get(record.fingerprint)
        if current is None or current.version != record.version:
            raise Conflict(record.fingerprint)
        del self.records[record.fingerprint]

    def put_tombstone(self, fingerprint: str, starts_at: str, now: datetime) -> None:
        new = start_micros(starts_at)
        if new is None:
            return  # an unparseable time could never mark a firing stale
        old = self.tombstones.get(fingerprint)
        if old is None or start_micros(old) <= new:
            self.tombstones[fingerprint] = starts_at

    def tombstone(self, fingerprint: str) -> str | None:
        return self.tombstones.get(fingerprint)

    def active(self) -> list[Record]:
        return [self.get(fp) for fp in sorted(self.records)]

    def suppressions(self) -> list[Suppression]:
        return list(self.windows.values())

    def put_suppression(self, s: Suppression) -> None:
        self.windows[s.id] = s

    def delete_suppression(self, sid: str) -> bool:
        return self.windows.pop(sid, None) is not None


# --------------------------------------------------------------------- dynamo


class DynamoStore:
    def __init__(self, table):
        self.table = table

    @staticmethod
    def _key(fp: str) -> dict:
        return {"pk": f"alert#{fp}"}

    def get(self, fingerprint: str) -> Record | None:
        item = self.table.get_item(Key=self._key(fingerprint), ConsistentRead=True).get("Item")
        if not item:
            return None
        rec = Record.from_json(item["doc"])
        rec.version = int(item["version"])
        return rec

    def create(self, record: Record) -> bool:
        try:
            self.table.put_item(
                Item={
                    **self._key(record.fingerprint),
                    "doc": record.to_json(),
                    "version": 1,
                    "expires_at": int((datetime.fromisoformat(record.first_seen) + RECORD_TTL).timestamp()),
                },
                ConditionExpression="attribute_not_exists(pk)",
            )
        except ClientError as err:
            if err.response["Error"]["Code"] == "ConditionalCheckFailedException":
                return False
            raise
        record.version = 1
        return True

    def save(self, record: Record) -> None:
        try:
            self.table.update_item(
                Key=self._key(record.fingerprint),
                # DynamoDB keywords are case-insensitive: a "set" case mutant is equivalent.
                UpdateExpression="SET doc = :doc, version = :next, expires_at = :exp",  # pragma: no mutate
                ConditionExpression="version = :expected",
                ExpressionAttributeValues={
                    ":doc": record.to_json(),
                    ":next": record.version + 1,
                    ":expected": record.version,
                    ":exp": int((datetime.fromisoformat(record.last_seen) + RECORD_TTL).timestamp()),
                },
            )
        except ClientError as err:
            if err.response["Error"]["Code"] == "ConditionalCheckFailedException":
                raise Conflict(record.fingerprint) from err
            raise
        record.version += 1

    def delete(self, record: Record) -> None:
        try:
            self.table.delete_item(
                Key=self._key(record.fingerprint),
                ConditionExpression="version = :expected",
                ExpressionAttributeValues={":expected": record.version},
            )
        except ClientError as err:
            if err.response["Error"]["Code"] == "ConditionalCheckFailedException":
                raise Conflict(record.fingerprint) from err
            raise

    def put_tombstone(self, fingerprint: str, starts_at: str, now: datetime) -> None:
        micros = start_micros(starts_at)
        if micros is None:
            return  # an unparseable time could never mark a firing stale
        try:
            self.table.put_item(
                Item={
                    "pk": f"tombstone#{fingerprint}",
                    "starts_at": starts_at,
                    "starts_us": micros,
                    "expires_at": int((now + TOMBSTONE_TTL).timestamp()),
                },
                # Never move back to an earlier episode (a redelivered or reordered resolve).
                ConditionExpression="attribute_not_exists(starts_us) or starts_us <= :us",
                ExpressionAttributeValues={":us": micros},
            )
        except ClientError as err:
            if err.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise

    def tombstone(self, fingerprint: str) -> str | None:
        item = self.table.get_item(Key={"pk": f"tombstone#{fingerprint}"}, ConsistentRead=True).get("Item")
        return item["starts_at"] if item else None

    def _scan(self, prefix: str) -> list[dict]:
        # Fine at lab/branch scale. At thousands of active alerts, add a GSI on
        # an item-type attribute and Query it instead.
        items, kwargs = [], {}
        while True:
            page = self.table.scan(
                FilterExpression="begins_with(pk, :p)", ExpressionAttributeValues={":p": prefix}, **kwargs
            )
            items += page["Items"]
            if "LastEvaluatedKey" not in page:
                return items
            kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]

    def active(self) -> list[Record]:
        out = []
        for item in self._scan("alert#"):
            rec = Record.from_json(item["doc"])
            rec.version = int(item["version"])
            out.append(rec)
        return sorted(out, key=lambda r: r.fingerprint)

    def suppressions(self) -> list[Suppression]:
        return [Suppression(**json.loads(i["doc"])) for i in self._scan("suppress#")]

    def put_suppression(self, s: Suppression) -> None:
        self.table.put_item(
            Item={
                "pk": f"suppress#{s.id}",
                "doc": json.dumps(asdict(s)),
                "expires_at": int((datetime.fromisoformat(s.ends) + timedelta(days=7)).timestamp()),
            }
        )

    def delete_suppression(self, sid: str) -> bool:
        resp = self.table.delete_item(Key={"pk": f"suppress#{sid}"}, ReturnValues="ALL_OLD")
        return "Attributes" in resp

    # --------------------------------------------------------- heartbeats

    def record_heartbeat(self, name: str, now: datetime) -> None:
        self.table.update_item(
            Key={"pk": f"heartbeat#{name}"},
            # "missing" is a DynamoDB reserved word, hence the #m alias.
            # DynamoDB keywords are case-insensitive: a "set" case mutant is equivalent.
            UpdateExpression="SET last_seen = :now, #m = if_not_exists(#m, :false)",  # pragma: no mutate
            ExpressionAttributeNames={"#m": "missing"},
            ExpressionAttributeValues={":now": ts(now), ":false": False},
        )

    def heartbeats(self) -> list[dict]:
        return self._scan("heartbeat#")

    def set_heartbeat_missing(self, name: str, missing: bool) -> None:
        self.table.update_item(
            Key={"pk": f"heartbeat#{name}"},
            # DynamoDB keywords are case-insensitive: a "set" case mutant is equivalent.
            UpdateExpression="SET #m = :m",  # pragma: no mutate
            ExpressionAttributeNames={"#m": "missing"},
            ExpressionAttributeValues={":m": missing},
        )
