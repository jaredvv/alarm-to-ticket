"""Routing and severity, including every default and fallback (mutation-testing survivors)."""

from alarm_to_ticket.routing import Route, Router


def test_empty_rules_fall_back_to_defaults():
    router = Router({})
    assert router.route({"team": "network"}) == Route(labels=(), assignees=())
    assert router.severity({"severity": "critical"}) == 3
    assert router.severity({}, impact_weight=1000) == 3  # no impact rules


def test_empty_severity_section_uses_defaults():
    router = Router({"routes": [], "default": {}, "severity": {}})
    assert router.severity({"severity": "critical"}, impact_weight=1000) == 3


def test_configured_default_severity_is_used():
    router = Router({"severity": {"labels": {"critical": 1}, "default": 4}})
    assert router.severity({}) == 4  # no severity label
    assert router.severity({"severity": "unknown"}) == 4
    assert router.severity({"severity": "critical"}) == 1


def test_route_without_match_is_a_catch_all_and_missing_keys_default_empty():
    router = Router({"routes": [{"labels": ["catch-all"]}, {"match": {}, "assignees": ["bob"]}]})
    assert router.route({}) == Route(labels=("catch-all",), assignees=())


def test_route_assignees_and_default_route_without_labels():
    router = Router(
        {
            "routes": [{"match": {"team": "net"}, "labels": ["team:net"], "assignees": ["alice", "bob"]}],
            "default": {"assignees": ["triage"]},
        }
    )
    assert router.route({"team": "net"}) == Route(labels=("team:net",), assignees=("alice", "bob"))
    assert router.route({"team": "obs"}) == Route(labels=(), assignees=("triage",))


def test_real_routing_table():
    router = Router.from_file()
    assert router.route({"team": "network"}) == Route(labels=("alert", "team:network"), assignees=())
    assert router.route({"team": "observability"}) == Route(labels=("alert", "team:observability"), assignees=())
    assert router.route({}) == Route(labels=("alert", "needs-triage"), assignees=())
    assert router.severity({}) == 3
    assert router.severity({"severity": "none"}) == 4


def test_impact_threshold_is_inclusive():
    router = Router.from_file()
    assert router.severity({"severity": "minor"}, impact_weight=24) == 3
    assert router.severity({"severity": "minor"}, impact_weight=25) == 2
    assert router.severity({"severity": "minor"}, impact_weight=99) == 2
    assert router.severity({"severity": "minor"}, impact_weight=100) == 1
    assert router.severity({"severity": "critical"}, impact_weight=25) == 1  # impact never lowers severity
