"""Exact-behaviour tests for maintenance windows: messages, boundaries and response shapes."""

import json
from datetime import UTC, datetime, timedelta

import pytest
from blast_radius.model import from_dict

from alarm_to_ticket import maintenance
from alarm_to_ticket.maintenance import BadRequest, handle, operator_for, plan
from alarm_to_ticket.store import MemoryStore, Suppression, ts

NOW = datetime(2026, 12, 5, 22, 0, tzinfo=UTC)
TOPO = from_dict({"nodes": {"core": {}, "fw": {"requires": ["core"]}, "vpn": {"requires": ["fw"]}, "lone": {}}})
JSON = {"content-type": "application/json"}


def body(**kw):
    return {"reason": "firewall upgrade", "nodes": ["fw"], "duration_minutes": 30, **kw}


def rejects(payload, topology=TOPO) -> str:
    with pytest.raises(BadRequest) as err:
        plan(payload, topology, NOW)
    return str(err.value)


# ------------------------------------------------------------------ plan: messages


@pytest.mark.parametrize(
    ("payload", "message"),
    [
        ([], "body must be a JSON object"),
        (body(match={"team": 1}), "match must be a mapping of label -> string"),
        (body(nodes="fw"), "nodes must be a list of node names"),
        (body(nodes=[]), "give match labels, nodes, or both; a window can't cover everything"),
        (body(duration_minutes="abc"), "duration_minutes must be a whole number"),
        (body(duration_minutes=5.9), "duration_minutes must be a whole number"),
        (body(duration_minutes=5.0), "duration_minutes must be a whole number"),
        (body(duration_minutes=True), "duration_minutes must be a whole number"),
        (body(duration_minutes=None), "duration_minutes must be a whole number"),
        (body(duration_minutes=[5]), "duration_minutes must be a whole number"),
        (body(starts=1764972000), "bad timestamp: fromisoformat: argument must be str"),
        (body(ends=["2026-12-06T01:00:00+00:00"]), "bad timestamp: fromisoformat: argument must be str"),
        ({"reason": "r", "nodes": ["fw"]}, "give ends or duration_minutes"),
        (body(starts="2026-12-05T23:00:00"), "timestamps need a timezone, e.g. 2026-12-05T22:00:00+00:00"),
        (body(nodes=["nope", "gone"]), "unknown node(s): nope, gone"),
    ],
)
def test_plan_error_messages_are_exact(payload, message):
    assert rejects(payload) == message


def test_node_window_without_topology_message():
    assert rejects(body(), topology=None) == "node-scoped windows need a topology; use match labels instead"


# ------------------------------------------------------------------ plan: boundaries


def test_zero_length_window_is_rejected():
    starts = "2026-12-06T01:00:00+00:00"
    assert rejects(body(starts=starts, ends=starts)) == "ends must be after starts"


def test_window_ending_exactly_now_is_already_over():
    assert rejects(body(starts="2026-12-05T21:00:00+00:00", ends=ts(NOW))) == "window is already over"


def test_explicit_window_of_exactly_seven_days_is_allowed():
    s = plan(body(starts="2026-12-06T00:00:00+00:00", ends="2026-12-13T00:00:00+00:00"), TOPO, NOW)
    assert (s.starts, s.ends) == ("2026-12-06T00:00:00+00:00", "2026-12-13T00:00:00+00:00")


def test_explicit_window_one_second_over_seven_days_is_rejected():
    payload = body(starts="2026-12-06T00:00:00+00:00", ends="2026-12-13T00:00:01+00:00")
    assert rejects(payload) == "windows are limited to 7 days"


def test_duration_of_exactly_seven_days_is_allowed():
    s = plan(body(duration_minutes=7 * 24 * 60), TOPO, NOW)
    assert (s.starts, s.ends) == ("2026-12-05T22:00:00+00:00", "2026-12-12T22:00:00+00:00")


def test_duration_one_minute_over_seven_days_is_rejected():
    assert rejects(body(duration_minutes=7 * 24 * 60 + 1)) == "windows are limited to 7 days"


def test_duration_may_be_a_string_of_an_integer():
    s = plan(body(duration_minutes="45"), TOPO, NOW)
    assert s.ends == ts(NOW + timedelta(minutes=45))


def test_one_minute_duration_is_allowed():
    s = plan(body(duration_minutes=1), TOPO, NOW)
    assert (s.starts, s.ends) == ("2026-12-05T22:00:00+00:00", "2026-12-05T22:01:00+00:00")


# ------------------------------------------------------------------ plan: the window itself


def test_planned_window_is_complete():
    s = plan(body(match={"site": "lab"}, nodes=["vpn", "fw"]), TOPO, NOW)
    assert len(s.id) == 12 and int(s.id, 16) >= 0
    assert s == Suppression(
        id=s.id,
        starts="2026-12-05T22:00:00+00:00",
        ends="2026-12-05T22:30:00+00:00",
        reason="firewall upgrade",
        match={"site": "lab"},
        nodes=["fw", "vpn"],
        covered=["fw", "vpn"],
        created_by="api",
    )


def test_downstream_always_includes_the_named_nodes():
    assert plan(body(nodes=["lone"], include_downstream=True), TOPO, NOW).covered == ["lone"]
    assert plan(body(nodes=["core"], include_downstream=True), TOPO, NOW).covered == ["core", "fw", "vpn"]


# ------------------------------------------------------------------ handle


def window(sid, starts, ends):
    return Suppression(id=sid, starts=ts(starts), ends=ts(ends), reason="r", match={"a": "b"})


def test_unknown_or_missing_route_is_a_full_404():
    store = MemoryStore()
    assert handle({"routeKey": "PUT /x"}, store, TOPO, NOW) == {
        "statusCode": 404,
        "headers": JSON,
        "body": json.dumps({"error": "no route PUT /x"}),
    }
    assert handle({}, store, TOPO, NOW) == {"statusCode": 404, "headers": JSON, "body": '{"error": "no route "}'}


def test_list_is_sorted_by_start_and_drops_windows_ending_now():
    store = MemoryStore()
    later = window("b", NOW + timedelta(hours=2), NOW + timedelta(hours=3))
    sooner = window("a", NOW - timedelta(hours=1), NOW + timedelta(hours=1))
    for s in (later, window("ended", NOW - timedelta(hours=1), NOW), sooner):
        store.put_suppression(s)
    resp = handle({"routeKey": "GET /suppressions"}, store, TOPO, NOW)
    assert resp == {
        "statusCode": 200,
        "headers": JSON,
        "body": json.dumps({"suppressions": [sooner.__dict__, later.__dict__]}),
    }


class SpyStore(MemoryStore):
    def __init__(self):
        super().__init__()
        self.deleted = []

    def delete_suppression(self, sid):
        self.deleted.append(sid)
        return super().delete_suppression(sid)


def test_delete_responses_and_missing_id():
    store = SpyStore()
    store.put_suppression(window("abc", NOW, NOW + timedelta(hours=1)))
    event = {"routeKey": "DELETE /suppressions/{id}", "pathParameters": {"id": "abc"}}
    assert handle(event, store, TOPO, NOW) == {"statusCode": 204, "headers": JSON, "body": "{}"}
    assert handle(event, store, TOPO, NOW) == {"statusCode": 404, "headers": JSON, "body": "{}"}
    assert handle({"routeKey": "DELETE /suppressions/{id}"}, store, TOPO, NOW)["statusCode"] == 404
    assert store.deleted == ["abc", "abc", ""]


def test_post_without_body_is_treated_as_empty_object():
    resp = handle({"routeKey": "POST /suppressions"}, MemoryStore(), TOPO, NOW)
    assert resp == {"statusCode": 400, "headers": JSON, "body": json.dumps({"error": "reason is required"})}


def test_base64_bodies_are_decoded():
    import base64

    encoded = base64.b64encode(json.dumps(body(dry_run=True)).encode()).decode()
    event = {"routeKey": "POST /suppressions", "body": encoded, "isBase64Encoded": True}
    resp = handle(event, MemoryStore(), TOPO, NOW)
    assert resp["statusCode"] == 200 and json.loads(resp["body"])["covers_nodes"] == 1
    event["body"] = "e30"  # bad padding
    assert handle(event, MemoryStore(), TOPO, NOW) == {
        "statusCode": 400,
        "headers": JSON,
        "body": json.dumps({"error": "body is not valid base64-encoded UTF-8"}),
    }
    # An empty base64 body is an empty object, like an empty plain one.
    event["body"] = ""
    assert json.loads(handle(event, MemoryStore(), TOPO, NOW)["body"]) == {"error": "reason is required"}


def test_post_default_operator_is_api():
    store = MemoryStore()
    resp = handle({"routeKey": "POST /suppressions", "body": json.dumps(body())}, store, TOPO, NOW)
    out = json.loads(resp["body"])
    assert (resp["statusCode"], resp["headers"]) == (201, JSON)
    assert out["suppression"]["created_by"] == "api" and out["covers_nodes"] == 1
    assert [s.created_by for s in store.suppressions()] == ["api"]


# ------------------------------------------------------------------ auth


def test_operator_without_a_name_is_called_operator():
    assert operator_for("tok", {"token": "tok"}) == "operator"
    assert operator_for("tok", {"name": "", "token": "tok"}) == "operator"
    assert operator_for("nope", {"token": "tok"}) is None


def test_unauthorized_is_a_full_401(monkeypatch):
    from alarm_to_ticket import aws

    monkeypatch.setattr(aws, "operator_secret", lambda: {"token": "right"})
    event = {"routeKey": "GET /suppressions", "headers": {"Authorization": "Bearer wrong"}}
    assert maintenance.handler(event) == {
        "statusCode": 401,
        "headers": JSON,
        "body": json.dumps({"error": "unauthorized"}),
    }
