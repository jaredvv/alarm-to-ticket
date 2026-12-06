"""Minimal GitHub Issues client (stdlib only, so the Lambda needs no layers)."""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from collections.abc import Callable
from typing import Protocol


class TicketGone(Exception):
    """The issue was deleted or transferred (HTTP 404/410). Nothing more can be done on it."""


class TicketSystem(Protocol):
    def open(self, title: str, body: str, labels: list[str], assignees: list[str]) -> int: ...
    def comment(self, number: int, body: str) -> None: ...
    def add_labels(self, number: int, labels: list[str]) -> None: ...
    def close(self, number: int) -> None: ...


class GitHubIssues:
    def __init__(
        self, repo: str, token: str | Callable[[], str], api: str = "https://api.github.com", timeout: float = 10
    ):
        self.base = f"{api}/repos/{repo}/issues"
        # A callable is read on every request, so a replaced or rotated token is picked up
        # without waiting for the Lambda container to be recycled.
        self._token = token if callable(token) else (lambda: token)
        self.timeout = timeout

    def _call(self, method: str, url: str, body: dict) -> dict:
        req = urllib.request.Request(
            url,
            method=method,
            data=json.dumps(body).encode(),
            # urllib normalizes header-name case, so mutmut's case-flip mutants here are equivalent;
            # tests/test_github.py pins the exact values instead.
            headers={
                "Authorization": f"Bearer {self._token()}",  # pragma: no mutate
                "Accept": "application/vnd.github+json",  # pragma: no mutate
                "X-GitHub-Api-Version": "2022-11-28",  # pragma: no mutate
                "User-Agent": "alarm-to-ticket",  # pragma: no mutate
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return json.load(resp)
        except urllib.error.HTTPError as err:
            if err.code in (404, 410) and url != self.base:
                raise TicketGone(f"{method} {url}: HTTP {err.code}") from err
            raise

    def open(self, title: str, body: str, labels: list[str], assignees: list[str]) -> int:
        issue = self._call("POST", self.base, {"title": title, "body": body, "labels": labels, "assignees": assignees})
        return issue["number"]

    def comment(self, number: int, body: str) -> None:
        self._call("POST", f"{self.base}/{number}/comments", {"body": body})

    def add_labels(self, number: int, labels: list[str]) -> None:
        self._call("POST", f"{self.base}/{number}/labels", {"labels": labels})

    def close(self, number: int) -> None:
        self._call("PATCH", f"{self.base}/{number}", {"state": "closed", "state_reason": "completed"})
