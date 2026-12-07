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


def _whole_minutes(value) -> int:
    """An integer, or a string of one. Not a float (5.9 would silently become 5) or a bool (true is not 1)."""
    if isinstance(value, bool) or not isinstance(value, int | str):
        raise BadRequest("duration_minutes must be a whole number")
    try:
        return int(value)
    except ValueError as err:
        raise BadRequest("duration_minutes must be a whole number") from err


def plan(body: dict, topology, now: datetime, created_by: str = "api") -> Suppression:
    """Validate a request and work out exactly what it covers. Raises BadRequest."""
    if not isinstance(body, dict):
        raise BadRequest("body must be a JSON object")
    reason = str(body.get("reason", "")).strip()
    if not reason:
        raise BadRequest("reason is required")
    match = body.get("match") or {}
    if not isinstance(match, dict) or not all(isinstance(v, str) for v in match.values()):
        raise BadRequest("match must be a mapping of label -> string")
    nodes = body.get("nodes") or []
    if not isinstance(nodes, list) or not all(isinstance(n, str) for n in nodes):
        raise BadRequest("nodes must be a list of node names")
    if not match and not nodes:
        raise BadRequest("give match labels, nodes, or both; a window can't cover everything")

    try:
        starts = datetime.fromisoformat(body["starts"]) if body.get("starts") else now
        ends = datetime.fromisoformat(body["ends"]) if body.get("ends") else None
    except (TypeError, ValueError) as err:  # TypeError: not a string
        raise BadRequest(f"bad timestamp: {err}") from err
    if ends is None:
        minutes = _whole_minutes(body.get("duration_minutes", 0))
        if minutes <= 0:
            raise BadRequest("give ends or duration_minutes")
        if minutes > MAX_WINDOW / timedelta(minutes=1):
            raise BadRequest(f"windows are limited to {MAX_WINDOW.days} days")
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

            covered = impact(topology, nodes).down  # always includes the named nodes themselves
        covered = sorted(covered)

    return Suppression(
        id=uuid.uuid4().hex[:12],
        starts=ts(starts),
        ends=ts(ends),
        reason=reason,
        match={str(k): v for k, v in match.items()},
        nodes=sorted(nodes),
        covered=covered,
        created_by=created_by,  # from the authenticated token, never from the request body
    )


def _response(status: int, body) -> dict:
    return {"statusCode": status, "headers": {"content-type": "application/json"}, "body": json.dumps(body)}


def handle(event: dict, store: Store, topology, now: datetime, operator: str = "api") -> dict:
    route = event.get("routeKey", "")
    if route == "GET /suppressions":
        windows = [s.__dict__ for s in store.suppressions() if datetime.fromisoformat(s.ends) > now]
        return _response(200, {"suppressions": sorted(windows, key=lambda s: s["starts"])})

    if route == "DELETE /suppressions/{id}":
        sid = (event.get("pathParameters") or {}).get("id", "")
        return _response(204 if store.delete_suppression(sid) else 404, {})

    if route == "POST /suppressions":
        from .ingest import request_body

        try:
            body = json.loads(request_body(event) or "{}")
            window = plan(body, topology, now, created_by=operator)
        except ValueError as err:  # undecodable body, bad JSON, or BadRequest
            return _response(400, {"error": str(err)})
        preview = {"suppression": window.__dict__, "covers_nodes": len(window.covered)}
        if body.get("dry_run"):  # anything truthy previews: the safe side
            return _response(200, {"dry_run": True, **preview})
        store.put_suppression(window)
        return _response(201, preview)

    return _response(404, {"error": f"no route {route}"})


def operator_for(token: str, secret: dict) -> str | None:
    """Who a token belongs to. The operator secret is {"name": ..., "token": ...}, plus
    optionally {"operators": {"alice": "<token>", ...}} for one token per person."""
    from .ingest import token_matches

    named = dict(secret.get("operators") or {})
    if secret.get("token"):
        named.setdefault(secret.get("name") or "operator", secret["token"])
    for name, expected in sorted(named.items()):
        if token_matches(token, str(expected)):
            return name
    return None


def handler(event: dict, context=None) -> dict:
    from . import aws, runtime
    from .ingest import bearer

    headers = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
    # Its own token, not the Alertmanager webhook's: anyone who can read the
    # Alertmanager config must not be able to silence alerts.
    operator = operator_for(bearer(headers), aws.operator_secret())
    if operator is None:
        return _response(401, {"error": "unauthorized"})
    return handle(event, runtime.store(), runtime.topology(), datetime.now(UTC), operator)
