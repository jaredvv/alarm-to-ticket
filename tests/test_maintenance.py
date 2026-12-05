import json
from datetime import UTC, datetime

import pytest
from blast_radius.model import from_dict

from alarm_to_ticket import maintenance
from alarm_to_ticket.maintenance import BadRequest, handle, plan
from alarm_to_ticket.store import MemoryStore
from conftest import OPERATOR_TOKEN, WEBHOOK_TOKEN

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


def test_bad_input_is_400_not_500():
    store = MemoryStore()
    for payload in (
        {"reason": "r", "match": {"a": "b"}, "duration_minutes": "abc"},
        {"reason": "r", "match": {"a": "b"}, "duration_minutes": 10**30},
        {"reason": "r", "nodes": [{"x": 1}], "duration_minutes": 5},
        [],
        "just a string",
    ):
        assert call(store, "POST /suppressions", payload)[0] == 400, payload
    assert store.suppressions() == []


@pytest.fixture
def operator_api(cloud, monkeypatch):
    from alarm_to_ticket import runtime

    runtime.store.cache_clear()
    monkeypatch.setattr(runtime, "topology", lambda: TOPO)
    yield runtime
    runtime.store.cache_clear()


def post(token, **extra):
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    event = {"routeKey": "POST /suppressions", "body": json.dumps(body(**extra)), "headers": headers}
    resp = maintenance.handler(event)
    return resp["statusCode"], json.loads(resp["body"])


def test_webhook_token_cannot_create_windows(operator_api):
    """The Alertmanager credential must not be able to silence alerts."""
    assert post(None)[0] == 401
    assert post("wrong")[0] == 401
    assert post(WEBHOOK_TOKEN)[0] == 401
    assert post("tökén")[0] == 401  # non-ASCII is a 401, not a crash
    assert operator_api.store().suppressions() == []


def test_created_by_comes_from_the_token_not_the_body(operator_api):
    status, out = post(OPERATOR_TOKEN, created_by="someone-else")
    assert (status, out["suppression"]["created_by"]) == (201, "oncall")
    status, out = post("alice-token")
    assert (status, out["suppression"]["created_by"]) == (201, "alice")
    assert sorted(s.created_by for s in operator_api.store().suppressions()) == ["alice", "oncall"]


def test_explicit_window_over_the_limit_is_rejected():
    with pytest.raises(BadRequest, match="limited to 7 days"):
        plan(body(starts="2026-12-06T00:00:00+00:00", ends="2026-12-14T00:00:00+00:00"), TOPO, NOW)
