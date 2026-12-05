"""Decide who owns an alert: labels and assignees for its ticket."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

from .alerts import Alert

DEFAULT_RULES = Path(__file__).with_name("routing.json")


@dataclass(frozen=True)
class Route:
    labels: tuple[str, ...]
    assignees: tuple[str, ...]


class Router:
    def __init__(self, rules: dict):
        self.routes = rules.get("routes", [])
        self.default = rules.get("default", {})
        self.severity_labels = rules.get("severity_labels", {})

    @classmethod
    def from_file(cls, path: Path = DEFAULT_RULES) -> Router:
        return cls(json.loads(path.read_text()))

    def route(self, alert: Alert) -> Route:
        """First route whose `match` labels all equal the alert's wins; otherwise the default."""
        chosen = next(
            (r for r in self.routes if all(alert.labels.get(k) == v for k, v in r.get("match", {}).items())),
            self.default,
        )
        labels = list(chosen.get("labels", []))
        severity = alert.labels.get("severity")
        if severity in self.severity_labels:
            labels.append(self.severity_labels[severity])
        return Route(labels=tuple(dict.fromkeys(labels)), assignees=tuple(chosen.get("assignees", [])))
