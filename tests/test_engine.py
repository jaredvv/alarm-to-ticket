from datetime import UTC, datetime, timedelta

import pytest
from blast_radius.model import from_dict

from alarm_to_ticket.alerts import Alert
from alarm_to_ticket.engine import Engine, Settings
from alarm_to_ticket.github import TicketGone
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


def alert(node="lone", status="firing", severity="minor", name="DeviceDown", team="network", starts_at=None) -> Alert:
    labels = {"alertname": name, "node": node, "severity": severity, "team": team}
    return Alert(
        fingerprint=f"{name}-{node}",
        status=status,
        alertname=name,
        labels=labels,
        annotations={"summary": f"{node}: {name}"},
        starts_at=starts_at,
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
    # aps waits on the root cause; vpn and fw are still in their hold
    assert [(o.action, o.fingerprint, o.detail) for o in outcomes] == [("deferred", "ApDown-aps", "for fw")]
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
    _interleave(e, lambda: e.store.delete(e.store.get("DeviceDown-lone")))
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


# ------------------------------------------------- review regressions
# Each test below reproduces a bug found in review; each failed before its fix.


def _before_first_get(e, fingerprint, action):
    """Run `action` (another Lambda's work) just before the engine's next read of `fingerprint`."""
    real_get = e.store.get
    pending = [action]

    def get(fp):
        if fp == fingerprint and pending:
            pending.pop()()
        return real_get(fp)

    e.store.get = get


def twin_of(e):
    """A second Lambda sharing the same store and ticket system."""
    return Engine(e.store, e.tickets, e.router, e.topology, e.settings)


def test_refire_racing_the_close_keeps_the_ticket(make):
    e = make()
    e.on_alert(alert(), at(0))
    e.sweep(at(120))
    e.on_alert(alert(status="resolved"), at(200))
    # The sweeper has scanned the record as resolving; the re-fire lands before it closes.
    _before_first_get(e, "DeviceDown-lone", lambda: twin_of(e).on_alert(alert(), at(499)))
    assert e.sweep(at(500)) == []
    rec = e.store.get("DeviceDown-lone")
    assert (rec.state, rec.issue, rec.flaps) == ("open", 1, 1)
    assert e.tickets.issues[1]["state"] == "open"
    assert e.on_alert(alert(), at(500 + 4 * 3600)).action == "deduplicated"  # no second ticket later
    assert len(e.tickets.issues) == 1


def test_firing_while_closing_waits_then_starts_a_new_episode(make):
    e = make()
    e.on_alert(alert(), at(0))
    e.sweep(at(120))
    e.on_alert(alert(status="resolved"), at(200))
    rec = e.store.get("DeviceDown-lone")
    rec.state = "closing"  # the sweeper has claimed it and is talking to GitHub
    e.store.save(rec)
    with pytest.raises(Conflict):
        e.on_alert(alert(), at(501))  # retried by the Lambda, never written over the close
    assert e.sweep(at(560))[0].action == "closed"  # an interrupted close is finished by the next sweep
    assert e.on_alert(alert(), at(561)).action == "pending"


def test_resolve_from_a_stale_read_cannot_orphan_a_new_ticket(make):
    e = make()
    e.on_alert(alert(), at(0))
    stale = e.store.get("DeviceDown-lone")  # the ticketer read it as pending...
    e.sweep(at(120))  # ...then the sweeper opened #1
    real_get = e.store.get
    e.store.get = lambda fp: stale if fp == "DeviceDown-lone" else real_get(fp)
    with pytest.raises(Conflict):
        e.on_alert(alert(status="resolved"), at(121))
    e.store.get = real_get
    assert e.on_alert(alert(status="resolved"), at(122)).action == "resolving"  # the retry sees #1
    (o,) = e.sweep(at(122 + 300))
    assert (o.action, o.issue) == ("closed", 1)


STARTS = "2026-12-05T09:59:58.123456789Z"  # Alertmanager sends nanoseconds


def test_resolve_arriving_before_its_firing_opens_nothing(make):
    e = make()
    assert e.on_alert(alert(status="resolved", starts_at=STARTS), at(0)).action == "ignored"
    assert e.on_alert(alert(starts_at=STARTS), at(5)).action == "stale"
    assert e.sweep(at(600)) == [] and e.tickets.issues == {}


def test_firing_retried_after_its_resolve_opens_nothing(make):
    e = make()
    e.on_alert(alert(starts_at=STARTS), at(0))
    assert e.on_alert(alert(status="resolved", starts_at=STARTS), at(30)).action == "absorbed"
    assert e.on_alert(alert(starts_at=STARTS), at(90)).action == "stale"  # the retry of the first event
    assert e.sweep(at(600)) == [] and e.tickets.issues == {}


def test_a_new_episode_after_a_resolve_is_not_stale(make):
    e = make()
    e.on_alert(alert(starts_at=STARTS), at(0))
    e.on_alert(alert(status="resolved", starts_at=STARTS), at(30))
    assert e.on_alert(alert(starts_at="2026-12-05T10:05:00Z"), at(300)).action == "pending"


def test_window_created_after_the_alert_still_covers_it(make):
    e = make()
    e.on_alert(alert("fw"), at(0))
    e.store.put_suppression(window(start=30, end=900, covered=["fw"]))
    (o,) = e.sweep(at(120))
    assert o.action == "suppressed" and e.tickets.issues == {}
    assert e.sweep(at(899)) == []
    assert e.sweep(at(900))[0].action == "opened"  # still down after the window


def test_child_of_a_closed_parent_is_suppressed_by_window(make):
    e = make()
    e.on_alert(alert("fw"), at(0))
    e.sweep(at(120))
    e.on_alert(alert("aps", name="ApDown"), at(130))
    e.sweep(at(250))
    e.store.put_suppression(window(start=260, end=2000, covered=["aps"]))
    e.on_alert(alert("fw", status="resolved"), at(300))
    e.sweep(at(600))  # parent closes
    (o,) = e.sweep(at(660))
    assert o.action == "suppressed" and len(e.tickets.issues) == 1


class FlakyTickets(RecordingTickets):
    """Issues in `broken` fail like a GitHub outage; issues in `gone` were deleted by hand."""

    def __init__(self, issues, broken=(), gone=()):
        super().__init__(issues)
        self.broken, self.gone = set(broken), set(gone)

    def _check(self, number):
        if number in self.gone:
            raise TicketGone(f"#{number}")
        if number in self.broken:
            raise ConnectionError("GitHub 502")

    def comment(self, number, body):
        self._check(number)
        super().comment(number, body)

    def close(self, number):
        self._check(number)
        super().close(number)


def _flaky(e, broken=(), gone=()):
    e.tickets = FlakyTickets(e.tickets.issues, broken, gone)
    return e.tickets


def test_one_failing_record_does_not_stop_the_sweep(make):
    e = make()
    e.on_alert(alert("fw"), at(0))
    e.on_alert(alert("lan"), at(0))
    e.sweep(at(120))  # #1 fw, #2 lan
    for node in ("fw", "lan"):
        e.on_alert(alert(node, status="resolved"), at(200))
    e.on_alert(alert("lone"), at(400))
    _flaky(e, broken={1})
    outcomes = {o.fingerprint: o.action for o in e.sweep(at(520))}
    assert outcomes == {"DeviceDown-fw": "error", "DeviceDown-lan": "closed", "DeviceDown-lone": "opened"}
    e.tickets.broken.clear()
    assert [o.action for o in e.sweep(at(580))] == ["closed"]  # the failed one is retried


def test_deleted_issue_does_not_wedge_the_record(make):
    e = make()
    e.on_alert(alert(), at(0))
    e.sweep(at(120))
    e.on_alert(alert(status="resolved"), at(200))
    _flaky(e, gone={1})
    (o,) = e.sweep(at(500))
    assert o.action == "closed" and e.store.active() == []


def test_child_opens_its_own_ticket_if_parent_issue_was_deleted(make):
    e = make()
    e.on_alert(alert("fw"), at(0))
    e.sweep(at(120))
    _flaky(e, gone={1})
    e.on_alert(alert("aps", name="ApDown"), at(130))
    (o,) = e.sweep(at(250))
    assert (o.action, o.issue) == ("opened", 2)


def test_child_follows_parent_that_closed_and_refired(make):
    e = make()
    e.on_alert(alert("fw"), at(0))
    e.sweep(at(120))
    e.on_alert(alert("aps", name="ApDown"), at(130))
    e.sweep(at(250))
    e.on_alert(alert("fw", status="resolved"), at(300))
    e.sweep(at(600))  # #1 closed
    e.on_alert(alert("fw"), at(610))  # parent re-fires: new pending record, same fingerprint
    assert [o.action for o in e.sweep(at(660))] == ["deferred"]  # child waits for the new parent
    assert [o.action for o in e.sweep(at(730))] == ["opened", "folded"]
    assert "Also down: `ApDown` on `aps`" in e.tickets.issues[2]["comments"][0]
    assert e.store.get("ApDown-aps").parent_issue == 2


def test_refire_comment_failure_is_retried_with_the_flapping_label(make):
    e = make(flap_threshold=1)
    e.on_alert(alert(), at(0))
    e.sweep(at(120))
    e.on_alert(alert(status="resolved"), at(200))
    _flaky(e, broken={1})
    with pytest.raises(ConnectionError):
        e.on_alert(alert(), at(210))
    assert e.store.get("DeviceDown-lone").state == "resolving"  # nothing half-applied
    e.tickets.broken.clear()
    assert e.on_alert(alert(), at(220)).action == "refired"
    assert "flapping" in e.tickets.issues[1]["labels"]


def test_sweep_stops_starting_work_when_out_of_time(make):
    e = make()
    e.settings = Settings(OPEN, CLOSE, sweep_budget=timedelta(seconds=10))
    ticks = iter(range(0, 1000, 4))  # each record "takes" 4 seconds
    e.clock = lambda: next(ticks)
    for node in ("lone", "lan", "fw"):
        e.on_alert(alert(node), at(0))
    outcomes = e.sweep(at(120))
    assert [o.action for o in outcomes] == ["opened", "opened", "out-of-time"]
    assert outcomes[-1].detail == "1 left for the next sweep"
    assert [o.action for o in e.sweep(at(180))] == ["opened"]
    assert len(e.tickets.issues) == 3


def test_refire_during_the_github_close_is_not_lost(make):
    e = make()
    e.on_alert(alert(), at(0))
    e.sweep(at(120))
    e.on_alert(alert(status="resolved"), at(200))
    twin = twin_of(e)
    raised = []

    class RefireDuringClose(RecordingTickets):
        def close(self, number):
            try:
                twin.on_alert(alert(), at(500))  # lands while GitHub is closing the issue
            except Conflict:
                raised.append(True)  # the Lambda retries it after the close
            super().close(number)

    e.tickets = twin.tickets = RefireDuringClose(e.tickets.issues)
    assert [o.action for o in e.sweep(at(500))] == ["closed"]
    assert raised == [True] and e.store.get("DeviceDown-lone") is None
    assert e.on_alert(alert(), at(501)).action == "pending"  # the retry starts a new episode


def test_child_moves_to_parent_ticket_reopened_between_sweeps(make):
    e = make()
    e.on_alert(alert("fw"), at(0))
    e.sweep(at(120))
    e.on_alert(alert("aps", name="ApDown"), at(130))
    e.sweep(at(250))
    e.on_alert(alert("fw", status="resolved"), at(300))
    e.sweep(at(600))  # #1 closed
    e.settings = Settings(timedelta(0), CLOSE)  # no open hold: the re-fire opens #2 at once
    assert e.on_alert(alert("fw"), at(610)).issue == 2
    assert [o.action for o in e.sweep(at(660))] == ["folded"]
    assert "Also down: `ApDown` on `aps`" in e.tickets.issues[2]["comments"][0]


def test_records_changed_since_the_scan_are_left_alone(make):
    """Another invocation got there first: between the sweep's scan and activation one
    record was deleted and another moved on. Neither may be opened again."""
    from dataclasses import replace

    e = make()
    e.on_alert(alert("lone"), at(0))
    e.on_alert(alert("lan", name="LanDown"), at(0))
    scanned, real_get = e.store.active(), e.store.get
    e.store.active = lambda: scanned

    def racing_get(fp):
        r = real_get(fp)
        return None if fp == "DeviceDown-lone" else replace(r, state="open")

    e.store.get = racing_get
    assert e.sweep(at(120)) == []
    assert e.tickets.issues == {}


def test_tombstone_follows_the_latest_episode_after_a_refire(make):
    """A re-fire starts a new episode. When the ticket closes, a late firing of *that* episode
    must be recognised as stale, not open a second ticket that never closes."""
    e = make()
    first, second = "2026-12-05T10:00:00+00:00", "2026-12-05T10:10:00+00:00"
    e.on_alert(alert(starts_at=first), at(0))
    e.sweep(at(180))  # #1
    e.on_alert(alert(status="resolved", starts_at=first), at(480))
    assert e.on_alert(alert(starts_at=second), at(600)).action == "refired"
    e.on_alert(alert(status="resolved", starts_at=second), at(720))
    assert [o.action for o in e.sweep(at(1080))] == ["closed"]
    assert e.store.tombstone("DeviceDown-lone") == second
    assert e.on_alert(alert(starts_at=second), at(1200)).action == "stale"  # retried firing of episode 2
    assert e.sweep(at(1380)) == []
    assert {n: i["state"] for n, i in e.tickets.issues.items()} == {1: "closed"}


def test_resolve_redelivered_from_an_earlier_episode_is_ignored(make):
    """An old episode's resolve, redelivered while a new episode is firing, must neither absorb
    the new alert nor leave a tombstone that marks the new episode stale."""
    e = make()
    first, second = "2026-12-05T10:00:00+00:00", "2026-12-05T10:30:00+00:00"
    e.on_alert(alert(starts_at=first), at(0))
    e.sweep(at(180))  # #1
    e.on_alert(alert(status="resolved", starts_at=first), at(600))
    e.sweep(at(960))  # #1 closed
    e.on_alert(alert(starts_at=second), at(1800))  # new episode
    assert e.on_alert(alert(status="resolved", starts_at=first), at(1860)).action == "stale"
    assert e.on_alert(alert(starts_at=second), at(2040)).action == "deduplicated"  # Alertmanager repeat
    assert [(o.action, o.issue) for o in e.sweep(at(2040))] == [("opened", 2)]
    assert e.store.get("DeviceDown-lone").state == "open"


def test_fold_comment_is_not_repeated_when_its_save_conflicts(make):
    """The "Also down" comment is posted before the fold is saved. A repeat notification that
    wins the race must not make the next sweep post it again."""
    e = make()
    e.on_alert(alert("fw"), at(0))
    e.sweep(at(120))  # #1
    e.on_alert(alert("aps"), at(130))
    _interleave(e, lambda: twin_of(e).on_alert(alert("aps"), at(249)))
    assert [o.action for o in e.sweep(at(250))] == ["folded"]
    rec = e.store.get("DeviceDown-aps")
    assert (rec.state, rec.parent_issue, rec.occurrences) == ("folded", 1, 2)  # both writes kept
    assert e.sweep(at(310)) == []
    assert len(e.tickets.issues[1]["comments"]) == 1


def test_linking_stops_when_the_sweep_is_out_of_time(make):
    """Each link is a GitHub call; a root cause with many earlier tickets must not run the
    sweeper past its timeout."""
    e = make()
    e.settings = Settings(OPEN, CLOSE, sweep_budget=timedelta(seconds=10))
    e.on_alert(alert("aps"), at(0))
    e.sweep(at(120))  # #1
    e.on_alert(alert("lan"), at(0))
    e.sweep(at(180))  # #2
    e.on_alert(alert("core"), at(200))
    ticks = iter([0, 0, 10])  # out of time right after the root's ticket is opened and recorded
    e.clock = lambda: next(ticks)
    assert [(o.action, o.issue) for o in e.sweep(at(320))] == [("opened", 3)]
    assert e.store.get("DeviceDown-core").issue == 3
    assert e.tickets.issues[1]["comments"] == e.tickets.issues[2]["comments"] == []
