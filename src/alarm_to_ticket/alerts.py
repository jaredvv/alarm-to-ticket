"""Normalize incoming alerts into one event shape."""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass, field

EVENT_SOURCE = "alarm-to-ticket"
EVENT_DETAIL_TYPE = "Alert"
HEARTBEAT_ALERTNAME = "Watchdog"


class InvalidPayload(ValueError):
    pass


@dataclass(frozen=True)
class Alert:
    fingerprint: str
    status: str  # "firing" | "resolved"
    alertname: str
    labels: dict[str, str]
    annotations: dict[str, str] = field(default_factory=dict)
    starts_at: str | None = None
    ends_at: str | None = None
    generator_url: str | None = None
    source: str = "alertmanager"

    @property
    def summary(self) -> str:
        return self.annotations.get("summary") or self.alertname

    def to_detail(self) -> dict:
        return asdict(self)

    @staticmethod
    def from_detail(detail: dict) -> Alert:
        return Alert(**detail)


def fingerprint(labels: dict[str, str]) -> str:
    """Stable id for an alert: the same labels always give the same fingerprint."""
    canonical = json.dumps(labels, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()[:16]


def from_alertmanager(payload: dict) -> list[Alert]:
    """Parse an Alertmanager webhook (version 4) body."""
    if not isinstance(payload, dict) or not isinstance(payload.get("alerts"), list):
        raise InvalidPayload("expected an Alertmanager webhook body with an 'alerts' list")

    alerts = []
    for raw in payload["alerts"]:
        if not isinstance(raw, dict) or not all(isinstance(raw.get(k) or {}, dict) for k in ("labels", "annotations")):
            raise InvalidPayload(f"alert, its labels and its annotations must be objects: {raw!r}")
        labels = raw.get("labels") or {}
        status = raw.get("status")
        if "alertname" not in labels or status not in ("firing", "resolved"):
            raise InvalidPayload(f"alert missing alertname or valid status: {raw!r}")
        alerts.append(
            Alert(
                fingerprint=raw.get("fingerprint") or fingerprint(labels),
                status=status,
                alertname=labels["alertname"],
                labels=labels,
                annotations=raw.get("annotations") or {},
                starts_at=raw.get("startsAt"),
                ends_at=raw.get("endsAt"),
                generator_url=raw.get("generatorURL"),
            )
        )
    return alerts
