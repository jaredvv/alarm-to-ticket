"""Maintenance windows: suppress tickets for planned work, with a blast-radius preview.

    POST   /suppressions          create (or preview with "dry_run": true)
    GET    /suppressions          list
    DELETE /suppressions/{id}     end early

A window scopes by alert labels (`match`), by topology nodes (`nodes`), or
both. With `include_downstream`, everything that would go down if those nodes
failed is covered too, so rebooting a branch firewall also covers the VPN and
APs behind it. The covered set is computed and shown when the window is
created, and frozen, so a topology change mid-window can't widen it unseen.
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime, timedelta

from .store import Store, Suppression, ts

MAX_WINDOW = timedelta(days=7)


class BadRequest(ValueError):
    pass


def plan(body: dict, topology, now: datetime) -> Suppression:
    """Validate a request and work out exactly what it covers. Raises BadRequest."""
    reason = str(body.get("reason", "")).strip()
    if not reason:
        raise BadRequest("reason is required")
    match = body.get("match") or {}
    if not isinstance(match, dict) or not all(isinstance(v, str) for v in match.values()):
        raise BadRequest("match must be a mapping of label -> string")
    nodes = body.get("nodes") or []
    if not isinstance(nodes, list):
        raise BadRequest("nodes must be a list")
    if not match and not nodes:
        raise BadRequest("give match labels, nodes, or both; a window can't cover everything")

    try:
        starts = datetime.fromisoformat(body["starts"]) if body.get("starts") else now
        ends = datetime.fromisoformat(body["ends"]) if body.get("ends") else None
    except ValueError as err:
        raise BadRequest(f"bad timestamp: {err}") from err
    if ends is None:
        minutes = int(body.get("duration_minutes", 0))
        if minutes <= 0:
            raise BadRequest("give ends or duration_minutes")
        ends = starts + timedelta(minutes=minutes)
    for t in (starts, ends):
        if t.tzinfo is None:
            raise BadRequest("timestamps need a timezone, e.g. 2026-12-05T22:00:00+00:00")
    if ends <= starts:
        raise BadRequest("ends must be after starts")
    if ends - starts > MAX_WINDOW:
        raise BadRequest(f"windows are limited to {MAX_WINDOW.days} days")
    if ends <= now:
        raise BadRequest("window is already over")

    covered: list[str] = []
    if nodes:
        if topology is None:
            raise BadRequest("node-scoped windows need a topology; use match labels instead")
        unknown = [n for n in nodes if n not in topology.nodes]
        if unknown:
            raise BadRequest(f"unknown node(s): {', '.join(unknown)}")
        covered = set(nodes)
        if body.get("include_downstream"):
            from blast_radius import impact

            covered |= impact(topology, nodes).down
        covered = sorted(covered)

    return Suppression(
        id=uuid.uuid4().hex[:12],
        starts=ts(starts),
        ends=ts(ends),
        reason=reason,
        match={str(k): v for k, v in match.items()},
        nodes=sorted(nodes),
        covered=covered,
        created_by=str(body.get("created_by", "api")),
    )


def _response(status: int, body) -> dict:
    return {"statusCode": status, "headers": {"content-type": "application/json"}, "body": json.dumps(body)}


def handle(event: dict, store: Store, topology, now: datetime) -> dict:
    route = event.get("routeKey", "")
    if route == "GET /suppressions":
        windows = [s.__dict__ for s in store.suppressions() if datetime.fromisoformat(s.ends) > now]
        return _response(200, {"suppressions": sorted(windows, key=lambda s: s["starts"])})

    if route == "DELETE /suppressions/{id}":
        sid = (event.get("pathParameters") or {}).get("id", "")
        return _response(204 if store.delete_suppression(sid) else 404, {})

    if route == "POST /suppressions":
        try:
            body = json.loads(event.get("body") or "{}")
            window = plan(body, topology, now)
        except (json.JSONDecodeError, BadRequest) as err:
            return _response(400, {"error": str(err)})
        preview = {"suppression": window.__dict__, "covers_nodes": len(window.covered)}
        if body.get("dry_run"):
            return _response(200, {"dry_run": True, **preview})
        store.put_suppression(window)
        return _response(201, preview)

    return _response(404, {"error": f"no route {route}"})


def handler(event: dict, context=None) -> dict:
    from . import runtime
    from .ingest import authorized

    headers = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
    if not authorized(headers):
        return _response(401, {"error": "unauthorized"})
    return handle(event, runtime.store(), runtime.topology(), datetime.now(UTC))
