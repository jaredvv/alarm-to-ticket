"""Minimal GitHub Issues client (stdlib only, so the Lambda needs no layers)."""

from __future__ import annotations

import json
import urllib.request
from typing import Protocol


class TicketSystem(Protocol):
    def open(self, title: str, body: str, labels: list[str], assignees: list[str]) -> int: ...
    def comment(self, number: int, body: str) -> None: ...
    def add_labels(self, number: int, labels: list[str]) -> None: ...
    def close(self, number: int) -> None: ...


class GitHubIssues:
    def __init__(self, repo: str, token: str, api: str = "https://api.github.com", timeout: float = 10):
        self.base = f"{api}/repos/{repo}/issues"
        self.token = token
        self.timeout = timeout

    def _call(self, method: str, url: str, body: dict) -> dict:
        req = urllib.request.Request(
            url,
            method=method,
            data=json.dumps(body).encode(),
            headers={
                "Authorization": f"Bearer {self.token}",
                "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": "2022-11-28",
                "User-Agent": "alarm-to-ticket",
            },
        )
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            return json.load(resp)

    def open(self, title: str, body: str, labels: list[str], assignees: list[str]) -> int:
        issue = self._call("POST", self.base, {"title": title, "body": body, "labels": labels, "assignees": assignees})
        return issue["number"]

    def comment(self, number: int, body: str) -> None:
        self._call("POST", f"{self.base}/{number}/comments", {"body": body})

    def add_labels(self, number: int, labels: list[str]) -> None:
        self._call("POST", f"{self.base}/{number}/labels", {"labels": labels})

    def close(self, number: int) -> None:
        self._call("PATCH", f"{self.base}/{number}", {"state": "closed", "state_reason": "completed"})
