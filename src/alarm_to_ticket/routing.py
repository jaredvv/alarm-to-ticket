"""Who owns an alert, and how bad is it."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

DEFAULT_RULES = Path(__file__).with_name("routing.json")


@dataclass(frozen=True)
class Route:
    labels: tuple[str, ...]
    assignees: tuple[str, ...]


class Router:
    def __init__(self, rules: dict):
        self.routes = rules.get("routes", [])
        self.default = rules.get("default", {})
        sev = rules.get("severity", {})
        self.label_severity: dict[str, int] = sev.get("labels", {})
        self.default_severity: int = sev.get("default", 3)
        # [{"min_weight": 100, "sev": 1}, ...]: impact can only raise severity, never lower it
        self.impact_rules = sorted(sev.get("impact", []), key=lambda r: -r["min_weight"])

    @classmethod
    def from_file(cls, path: Path = DEFAULT_RULES) -> Router:
        return cls(json.loads(path.read_text()))

    def route(self, labels: dict[str, str]) -> Route:
        """First route whose `match` labels all equal the alert's wins; otherwise the default."""
        chosen = next(
            (r for r in self.routes if all(labels.get(k) == v for k, v in r.get("match", {}).items())),
            self.default,
        )
        return Route(labels=tuple(chosen.get("labels", [])), assignees=tuple(chosen.get("assignees", [])))

    def severity(self, labels: dict[str, str], impact_weight: int | None = None) -> int:
        """1 is worst. The alert's own severity label, raised by how much depends on the failed node."""
        sev = self.label_severity.get(labels.get("severity", ""), self.default_severity)
        if impact_weight is not None:
            for rule in self.impact_rules:
                if impact_weight >= rule["min_weight"]:
                    sev = min(sev, rule["sev"])
                    break
        return sev
