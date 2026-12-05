from datetime import UTC, datetime, timedelta

import pytest
from blast_radius.model import from_dict

from alarm_to_ticket.alerts import Alert
from alarm_to_ticket.engine import Engine, Settings
from alarm_to_ticket.replay import RecordingTickets
from alarm_to_ticket.routing import Router
from alarm_to_ticket.store import Conflict, MemoryStore, Suppression, ts

T0 = datetime(2026, 12, 5, 10, 0, tzinfo=UTC)
OPEN, CLOSE = timedelta(seconds=120), timedelta(seconds=300)

# core ── fw ── vpn ── aps (weight 30)
#   └──── lan (weight 100)          lone (unrelated)
TOPOLOGY = from_dict(
    {
        "nodes": {
            "core": {},
            "fw": {"requires": ["core"]},
            "vpn": {"requires": ["fw"]},
            "aps": {"weight": 30, "requires": ["vpn"]},
            "lan": {"weight": 100, "requires": ["core"]},
            "lone": {},
        }
    }
)


def alert(node="lone", status="firing", severity="minor", name="DeviceDown", team="network") -> Alert:
    labels = {"alertname": name, "node": node, "severity": severity, "team": team}
    return Alert(
        fingerprint=f"{name}-{node}",
        status=status,
        alertname=name,
        labels=labels,
        annotations={"summary": f"{node}: {name}"},
    )


@pytest.fixture
def make():
    def _make(topology=TOPOLOGY, open_hold=OPEN, close_hold=CLOSE, flap_threshold=3):
        return Engine(
            MemoryStore(),
            RecordingTickets(),
            Router.from_file(),
            topology,
            Settings(open_hold, close_hold, flap_threshold),
        )

    return _make


def at(seconds: int) -> datetime:
    return T0 + timedelta(seconds=seconds)


# ------------------------------------------------------------------ holds


def test_open_hold_waits_then_opens(make):
    e = make()
    assert e.on_alert(alert(), at(0)).action == "pending"
    assert e.sweep(at(60)) == []
    assert e.tickets.issues == {}
    (o,) = e.sweep(at(120))
    assert (o.action, o.issue) == ("opened", 1)
    assert e.store.get("DeviceDown-lone").state == "open"


def test_blip_inside_open_hold_never_tickets(make):
    e = make()
    e.on_alert(alert(), at(0))
    assert e.on_alert(alert(status="resolved"), at(30)).action == "absorbed"
    assert e.sweep(at(600)) == []
    assert e.tickets.issues == {} and e.store.active() == []


def test_repeat_notifications_are_deduplicated(make):
    e = make()
    e.on_alert(alert(), at(0))
    assert e.on_alert(alert(), at(10)).action == "deduplicated"
    e.sweep(at(120))
    o = e.on_alert(alert(), at(130))
    assert (o.action, o.issue) == ("deduplicated", 1)
    assert e.store.get("DeviceDown-lone").occurrences == 3
    assert len(e.tickets.issues) == 1


def test_close_hold_then_close(make):
    e = make()
    e.on_alert(alert(), at(0))
    e.sweep(at(120))
    assert e.on_alert(alert(status="resolved"), at(200)).action == "resolving"
    assert e.on_alert(alert(status="resolved"), at(210)).action == "deduplicated"
    assert e.sweep(at(200 + 299)) == []
    (o,) = e.sweep(at(200 + 300))
    assert (o.action, o.issue) == ("closed", 1)
    assert e.tickets.issues[1]["state"] == "closed"
    assert e.tickets.issues[1]["comments"][-1].startswith("Resolved and quiet since")
    assert e.store.active() == []


def test_refire_in_close_hold_reuses_ticket_and_labels_flapping(make):
    e = make(flap_threshold=2)
    e.on_alert(alert(), at(0))
    e.sweep(at(120))
    for i, t in enumerate((200, 400), start=1):
        e.on_alert(alert(status="resolved"), at(t))
        o = e.on_alert(alert(), at(t + 60))
        assert (o.action, o.issue, o.detail) == ("refired", 1, f"flap {i}")
        assert ("flapping" in e.tickets.issues[1]["labels"]) is (i == 2)
    assert e.store.get("DeviceDown-lone").state == "open"
    assert len(e.tickets.issues) == 1


def test_zero_holds_behave_like_v1(make):
    e = make(topology=None, open_hold=timedelta(0), close_hold=timedelta(0))
    assert e.on_alert(alert(), at(0)).action == "opened"
    assert e.on_alert(alert(status="resolved"), at(1)).action == "closed"


def test_resolved_without_firing_is_ignored(make):
    assert make().on_alert(alert(status="resolved"), at(0)).action == "ignored"


def test_create_race_is_treated_as_existing(make):
    e = make()
    real_create = e.store.create

    def lose_race(rec):
        real_create(rec)  # another invocation got there first
        return False

    e.store.create = lose_race
    assert e.on_alert(alert(), at(0)).action == "deduplicated"


# ------------------------------------------------------------- severity


@pytest.mark.parametrize(
    ("node", "label", "sev"),
    [
        ("lone", "minor", 3),  # label only (weight 1)
        ("lone", "critical", 1),
        ("lone", "bogus", 3),  # unknown label -> default
        ("vpn", "minor", 2),  # vpn + aps = weight 31 >= 25
        ("core", "minor", 1),  # everything below = weight >= 100
        ("vpn", "critical", 1),  # impact never lowers severity
        ("core", "critical", 1),
    ],
)
def test_severity_matrix(make, node, label, sev):
    e = make()
    e.on_alert(alert(node, severity=label), at(0))
    (o,) = e.sweep(at(120))
    issue = e.tickets.issues[o.issue]
    assert issue["title"].startswith(f"[SEV{sev}] ")
    assert f"sev{sev}" in issue["labels"] and "team:network" in issue["labels"]


def test_unknown_team_gets_default_route(make):
    e = make()
    e.on_alert(alert(team="facilities"), at(0))
    e.sweep(at(120))
    assert "needs-triage" in e.tickets.issues[1]["labels"]


def test_body_shows_blast_radius(make):
    e = make()
    e.on_alert(alert("fw"), at(0))
    e.sweep(at(120))
    body = e.tickets.issues[1]["body"]
    assert "weight 32; 2 dependent node(s) `aps`, `vpn`" in body
    assert "<!-- fingerprint: DeviceDown-fw -->" in body


# -------------------------------------------------------------- folding


def test_children_fold_into_open_parent(make):
    e = make()
    e.on_alert(alert("fw"), at(0))
    e.sweep(at(120))
    e.on_alert(alert("aps", name="ApDown"), at(130))
    (o,) = e.sweep(at(250))
    assert (o.action, o.issue) == ("folded", 1)
    assert len(e.tickets.issues) == 1
    assert "Also down: `ApDown` on `aps` (explained by `fw`)" in e.tickets.issues[1]["comments"][-1]

    assert e.on_alert(alert("aps", status="resolved", name="ApDown"), at(300)).action == "child-resolved"
    assert e.tickets.issues[1]["comments"][-1].startswith("Recovered: `ApDown` on `aps`")


def test_children_arriving_first_wait_for_pending_parent(make):
    e = make()
    e.on_alert(alert("aps", name="ApDown"), at(0))
    e.on_alert(alert("vpn", name="PathDown"), at(5))
    e.on_alert(alert("fw"), at(60))  # root cause arrives last
    outcomes = e.sweep(at(120))
    assert [o.action for o in outcomes] == ["deferred"]  # aps waits; vpn and fw are still in their hold
    assert e.tickets.issues == {}

    outcomes = e.sweep(at(180))
    assert [o.action for o in outcomes] == ["opened", "folded", "folded"]  # parent first, topo order
    assert len(e.tickets.issues) == 1 and "fw" in e.tickets.issues[1]["title"]


def test_unrelated_nodes_are_not_folded(make):
    e = make()
    e.on_alert(alert("fw"), at(0))
    e.on_alert(alert("lone"), at(0))
    e.on_alert(alert("lan"), at(0))  # depends on core, not fw
    assert [o.action for o in e.sweep(at(120))] == ["opened", "opened", "opened"]


def test_alert_without_node_label_is_never_folded(make):
    e = make()
    e.on_alert(alert("fw"), at(0))
    e.sweep(at(120))
    nodeless = Alert("x", "firing", "HighCpu", {"alertname": "HighCpu", "team": "network"})
    e.on_alert(nodeless, at(130))
    assert e.sweep(at(250))[0].action == "opened"


def test_earlier_downstream_ticket_gets_pointer_to_root(make):
    e = make()
    e.on_alert(alert("aps", name="ApDown"), at(0))
    e.sweep(at(120))  # aps ticketed on its own: nothing upstream yet
    e.on_alert(alert("fw"), at(130))
    (o,) = e.sweep(at(250))
    assert (o.action, o.issue) == ("opened", 2)
    assert e.tickets.issues[1]["comments"] == ["Likely caused by #2 (`fw` is upstream)."]


def test_folded_child_promoted_when_parent_closes(make):
    e = make()
    e.on_alert(alert("fw"), at(0))
    e.sweep(at(120))
    e.on_alert(alert("aps", name="ApDown"), at(130))
    e.sweep(at(250))
    e.on_alert(alert("fw", status="resolved"), at(300))
    outcomes = e.sweep(at(600))
    assert [o.action for o in outcomes] == ["closed"]
    (o,) = e.sweep(at(660))  # aps still down on its own: it gets its own ticket now
    assert (o.action, o.issue) == ("opened", 2)
    assert e.store.get("ApDown-aps").parent is None


def test_refire_of_folded_child_stays_folded(make):
    e = make(close_hold=timedelta(0))
    e.on_alert(alert("fw"), at(0))
    e.sweep(at(120))
    e.on_alert(alert("aps", name="ApDown"), at(130))
    e.sweep(at(250))
    rec = e.store.get("ApDown-aps")
    rec.state = "resolving"  # folded children skip resolving; force it to check the refire path
    e.store.save(rec)
    assert e.on_alert(alert("aps", name="ApDown"), at(300)).action == "refired"
    assert e.store.get("ApDown-aps").state == "folded"


def test_no_topology_means_no_folding(make):
    e = make(topology=None)
    e.on_alert(alert("fw"), at(0))
    e.on_alert(alert("aps"), at(0))
    assert [o.action for o in e.sweep(at(120))] == ["opened", "opened"]


# ---------------------------------------------------------- maintenance


def window(start=0, end=600, **kw) -> Suppression:
    return Suppression(id="w1", starts=ts(at(start)), ends=ts(at(end)), reason="test", **kw)


def test_suppressed_alert_resolving_in_window_never_tickets(make):
    e = make()
    e.store.put_suppression(window(covered=["fw", "vpn", "aps"]))
    assert e.on_alert(alert("vpn"), at(10)).action == "suppressed"
    assert e.sweep(at(300)) == []
    assert e.on_alert(alert("vpn", status="resolved"), at(400)).action == "resolved-in-maintenance"
    assert e.tickets.issues == {}


def test_alert_still_firing_after_window_gets_ticket(make):
    e = make()
    e.store.put_suppression(window(covered=["fw"]))
    e.on_alert(alert("fw"), at(10))
    assert e.sweep(at(599)) == []
    (o,) = e.sweep(at(600))
    assert o.action == "opened"


def test_window_scopes(make):
    e = make()
    e.store.put_suppression(window(match={"team": "observability"}))
    assert e.on_alert(alert("lone", team="observability"), at(0)).action == "suppressed"
    assert e.on_alert(alert("fw"), at(0)).action == "pending"
    assert e.on_alert(alert("vpn"), at(700)).action == "pending"  # window over


def _interleave(e, during_save):
    """Run `during_save` (another invocation's write) just before the engine's next save."""
    real_save = e.store.save
    pending = [during_save]

    def save(rec):
        if pending:
            pending.pop()()
        real_save(rec)

    e.store.save = save


def test_repeat_notification_during_open_keeps_one_ticket(make):
    e = make()
    e.on_alert(alert(), at(0))
    # a second Lambda, sharing the store, handles a repeat notification mid-open
    twin = Engine(e.store, e.tickets, e.router, e.topology, e.settings)
    _interleave(e, lambda: twin.on_alert(alert(), at(119)))
    (o,) = e.sweep(at(120))
    assert (o.action, o.issue) == ("opened", 1)
    rec = e.store.get("DeviceDown-lone")
    assert (rec.state, rec.issue, rec.occurrences) == ("open", 1, 2)  # both writes kept
    assert e.sweep(at(240)) == [] and len(e.tickets.issues) == 1


def test_resolve_during_open_closes_the_new_ticket(make):
    e = make()
    e.on_alert(alert(), at(0))
    _interleave(e, lambda: e.store.delete("DeviceDown-lone"))
    e.sweep(at(120))
    assert e.tickets.issues[1]["state"] == "closed"
    assert e.store.active() == []


def test_persistent_conflict_flags_ticket_and_sweep_survives(make):
    e = make()
    e.on_alert(alert(), at(0))

    def always(rec):
        raise Conflict(rec.fingerprint)

    e.store.save = always
    assert e.sweep(at(120)) == []  # logged, retried next sweep
    assert e.tickets.issues[1]["comments"] == ["State update kept conflicting; this ticket may be a duplicate."]
