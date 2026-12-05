"""Alert and heartbeat state in DynamoDB.

One table, two kinds of item:

    pk = "alert#<fingerprint>"   state: opening | open, issue number, occurrences
    pk = "heartbeat#<name>"      last_seen, missing flag
"""

from __future__ import annotations

from datetime import datetime, timedelta

from botocore.exceptions import ClientError

ALERT_TTL = timedelta(days=30)  # safety net so abandoned items don't live forever


def _ts(dt: datetime) -> str:
    return dt.isoformat(timespec="seconds")


class AlertStore:
    def __init__(self, table):
        self.table = table

    # ---------------------------------------------------------------- alerts

    def claim(self, fingerprint: str, alertname: str, now: datetime) -> bool:
        """Atomically register a new firing alert. False if it is already known.

        The conditional write is what makes the pipeline safe against Alertmanager
        re-sending the same alert and against concurrent Lambda invocations.
        """
        try:
            self.table.put_item(
                Item={
                    "pk": f"alert#{fingerprint}",
                    "state": "opening",
                    "alertname": alertname,
                    "first_seen": _ts(now),
                    "last_seen": _ts(now),
                    "occurrences": 1,
                    "expires_at": int((now + ALERT_TTL).timestamp()),
                },
                ConditionExpression="attribute_not_exists(pk)",
            )
            return True
        except ClientError as err:
            if err.response["Error"]["Code"] == "ConditionalCheckFailedException":
                return False
            raise

    def touch(self, fingerprint: str, now: datetime) -> None:
        self.table.update_item(
            Key={"pk": f"alert#{fingerprint}"},
            UpdateExpression="SET last_seen = :now ADD occurrences :one",
            ExpressionAttributeValues={":now": _ts(now), ":one": 1},
        )

    def mark_open(self, fingerprint: str, issue: int) -> None:
        self.table.update_item(
            Key={"pk": f"alert#{fingerprint}"},
            UpdateExpression="SET #s = :open, issue = :issue",
            ExpressionAttributeNames={"#s": "state"},
            ExpressionAttributeValues={":open": "open", ":issue": issue},
        )

    def get(self, fingerprint: str) -> dict | None:
        return self.table.get_item(Key={"pk": f"alert#{fingerprint}"}).get("Item")

    def release(self, fingerprint: str) -> None:
        self.table.delete_item(Key={"pk": f"alert#{fingerprint}"})

    # ------------------------------------------------------------ heartbeats

    def record_heartbeat(self, name: str, now: datetime) -> None:
        self.table.update_item(
            Key={"pk": f"heartbeat#{name}"},
            # "missing" is a DynamoDB reserved word, hence the #m alias.
            UpdateExpression="SET last_seen = :now, #m = if_not_exists(#m, :false)",
            ExpressionAttributeNames={"#m": "missing"},
            ExpressionAttributeValues={":now": _ts(now), ":false": False},
        )

    def heartbeats(self) -> list[dict]:
        items, kwargs = [], {}
        while True:
            page = self.table.scan(
                FilterExpression="begins_with(pk, :p)", ExpressionAttributeValues={":p": "heartbeat#"}, **kwargs
            )
            items += page["Items"]
            if "LastEvaluatedKey" not in page:
                return items
            kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]

    def set_heartbeat_missing(self, name: str, missing: bool) -> None:
        self.table.update_item(
            Key={"pk": f"heartbeat#{name}"},
            UpdateExpression="SET #m = :m",
            ExpressionAttributeNames={"#m": "missing"},
            ExpressionAttributeValues={":m": missing},
        )
