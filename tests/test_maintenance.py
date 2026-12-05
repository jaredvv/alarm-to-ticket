import json
from datetime import UTC, datetime

import pytest
from blast_radius.model import from_dict

from alarm_to_ticket import maintenance
from alarm_to_ticket.maintenance import BadRequest, handle, plan
from alarm_to_ticket.store import MemoryStore
from conftest import WEBHOOK_TOKEN

NOW = datetime(2026, 12, 5, 22, 0, tzinfo=UTC)
TOPO = from_dict({"nodes": {"core": {}, "fw": {"requires": ["core"]}, "vpn": {"requires": ["fw"]}, "lone": {}}})


def body(**kw):
    return {"reason": "firewall upgrade", "nodes": ["fw"], "duration_minutes": 30, **kw}


def test_plan_defaults_to_now_and_scopes_to_named_nodes():
    s = plan(body(), TOPO, NOW)
    assert (s.starts, s.ends) == ("2026-12-05T22:00:00+00:00", "2026-12-05T22:30:00+00:00")
    assert (s.nodes, s.covered) == (["fw"], ["fw"])


def test_include_downstream_covers_dependents():
    assert plan(body(include_downstream=True), TOPO, NOW).covered == ["fw", "vpn"]


def test_explicit_times_and_label_only_window():
    s = plan(
        {
            "reason": "r",
            "match": {"team": "observability"},
            "starts": "2026-12-06T01:00:00+00:00",
            "ends": "2026-12-06T02:00:00+00:00",
        },
        None,
        NOW,
    )
    assert (s.match, s.covered, s.ends) == ({"team": "observability"}, [], "2026-12-06T02:00:00+00:00")


@pytest.mark.parametrize(
    ("override", "error"),
    [
        ({"reason": " "}, "reason is required"),
        ({"nodes": [], "match": {}}, "give match labels, nodes, or both"),
        ({"match": {"team": 1}}, "match must be a mapping"),
        ({"nodes": "fw"}, "nodes must be a list"),
        ({"nodes": ["nope"]}, "unknown node(s): nope"),
        ({"duration_minutes": 0}, "give ends or duration_minutes"),
        ({"starts": "2026-12-05T23:00:00"}, "timestamps need a timezone"),
        ({"starts": "tomorrow"}, "bad timestamp"),
        ({"ends": "2026-12-05T21:00:00+00:00", "starts": "2026-12-05T22:30:00+00:00"}, "ends must be after starts"),
        ({"ends": "2026-12-05T21:00:00+00:00", "starts": "2026-12-05T20:00:00+00:00"}, "already over"),
        ({"duration_minutes": 7 * 24 * 60 + 1}, "limited to 7 days"),
    ],
)
def test_plan_rejects(override, error):
    with pytest.raises(BadRequest, match=error.replace("(", r"\(").replace(")", r"\)")):
        plan(body(**override), TOPO, NOW)


def test_node_windows_need_a_topology():
    with pytest.raises(BadRequest, match="need a topology"):
        plan(body(), None, NOW)


def call(store, route, payload=None, sid=None):
    event = {"routeKey": route, "body": json.dumps(payload) if payload is not None else None}
    if sid:
        event["pathParameters"] = {"id": sid}
    resp = handle(event, store, TOPO, NOW)
    return resp["statusCode"], json.loads(resp["body"])


def test_dry_run_previews_without_saving():
    store = MemoryStore()
    status, out = call(store, "POST /suppressions", body(include_downstream=True, dry_run=True))
    assert (status, out["dry_run"], out["covers_nodes"]) == (200, True, 2)
    assert store.suppressions() == []


def test_create_list_delete():
    store = MemoryStore()
    status, out = call(store, "POST /suppressions", body())
    assert status == 201
    sid = out["suppression"]["id"]
    assert [s["id"] for s in call(store, "GET /suppressions")[1]["suppressions"]] == [sid]
    assert call(store, "DELETE /suppressions/{id}", sid=sid)[0] == 204
    assert call(store, "DELETE /suppressions/{id}", sid=sid)[0] == 404


def test_bad_requests_are_400_and_unknown_routes_404():
    store = MemoryStore()
    assert call(store, "POST /suppressions", {"nodes": ["fw"]}) == (400, {"error": "reason is required"})
    resp = handle({"routeKey": "POST /suppressions", "body": "not json"}, store, TOPO, NOW)
    assert resp["statusCode"] == 400
    assert call(store, "PUT /suppressions")[0] == 404


def test_handler_requires_the_webhook_token(cloud, monkeypatch):
    from alarm_to_ticket import runtime

    runtime.store.cache_clear()
    monkeypatch.setattr(runtime, "topology", lambda: TOPO)
    event = {"routeKey": "POST /suppressions", "body": json.dumps(body()), "headers": {}}
    assert maintenance.handler(event)["statusCode"] == 401
    event["headers"] = {"Authorization": f"Bearer {WEBHOOK_TOKEN}"}
    assert maintenance.handler(event)["statusCode"] == 201
    assert len(runtime.store().suppressions()) == 1
    runtime.store.cache_clear()
