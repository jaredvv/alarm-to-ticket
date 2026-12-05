"""Wire the engine to AWS from environment variables, once per Lambda container."""

from __future__ import annotations

import os
from datetime import timedelta
from functools import cache
from pathlib import Path

from . import aws
from .engine import Engine, Settings
from .github import GitHubIssues
from .routing import Router
from .store import DynamoStore

DEFAULT_TOPOLOGY = Path(__file__).with_name("topology.yml")


@cache
def store() -> DynamoStore:
    return DynamoStore(aws.table())


@cache
def topology():
    """The bundled topology, or None to run without folding and impact-based severity."""
    path = Path(os.environ.get("TOPOLOGY_FILE", DEFAULT_TOPOLOGY))
    if not path.exists():
        return None
    from blast_radius import load

    return load(path)


def settings() -> Settings:
    return Settings(
        open_hold=timedelta(seconds=int(os.environ.get("OPEN_HOLD_SECONDS", "120"))),
        close_hold=timedelta(seconds=int(os.environ.get("CLOSE_HOLD_SECONDS", "300"))),
        flap_threshold=int(os.environ.get("FLAP_THRESHOLD", "3")),
        sweep_budget=timedelta(seconds=int(os.environ.get("SWEEP_BUDGET_SECONDS", "45"))),
    )


@cache
def engine() -> Engine:
    return Engine(
        store=store(),
        tickets=GitHubIssues(repo=os.environ["GITHUB_REPO"], token=lambda: aws.secrets()["github_token"]),
        router=Router.from_file(),
        topology=topology(),
        settings=settings(),
    )
