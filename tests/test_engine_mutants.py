"""Edge cases of the engine pinned down exactly: outcomes, ticket text, tombstones and logs."""

import logging
from datetime import UTC, datetime, timedelta

import pytest
from blast_radius.model import from_dict

from alarm_to_ticket.alerts import Alert
from alarm_to_ticket.engine import Engine, Outcome, Settings
from alarm_to_ticket.github import TicketGone
from alarm_to_ticket.replay import RecordingTickets
from alarm_to_ticket.routing import Router
from alarm_to_ticket.store import Conflict, MemoryStore, Suppression, ts

T0 = datetime(2026, 12, 5, 10, 0, tzinfo=UTC)
OPEN, CLOSE = timedelta(seconds=120), timedelta(seconds=300)
STARTS = "2026-12-05T09:59:58Z"
LOGGER = "alarm_to_ticket.engine"

# core ── fw ── vpn ── aps
#   └──── lan                lone (unrelated)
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


class TombstoneStore(MemoryStore):
    """MemoryStore that also remembers when each tombstone was written and counts table scans."""

    def __init__(self):
        super().__init__()
        self.tombstoned_at: dict[str, datetime] = {}
        self.scans = {"active": 0, "suppressions": 0}

    def put_tombstone(self, fingerprint, starts_at, now):
        super().put_tombstone(fingerprint, starts_at, now)
        self.tombstoned_at[fingerprint] = now

    def active(self):
        self.scans["active"] += 1
        return super().active()

    def suppressions(self):
        self.scans["suppressions"] += 1
        return super().suppressions()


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


def alert(node="lone", status="firing", name="DeviceDown", team="network", starts_at=None, url=None) -> Alert:
    labels = {"alertname": name, "node": node, "severity": "minor", "team": team}
    return Alert(
        fingerprint=f"{name}-{node}",
        status=status,
        alertname=name,
        labels=labels,
        annotations={"summary": f"{node}: {name}"},
        starts_at=starts_at,
        generator_url=url,
    )


@pytest.fixture
def make():
    def _make(topology=TOPOLOGY, open_hold=OPEN, close_hold=CLOSE, router=None, **settings):
        return Engine(
            TombstoneStore(),
            RecordingTickets(),
            router or Router.from_file(),
            topology,
            Settings(open_hold, close_hold, **settings),
        )

    return _make


def at(seconds: int) -> datetime:
    return T0 + timedelta(seconds=seconds)


def window(start=0, end=600, **kw) -> Suppression:
    return Suppression(id="w1", starts=ts(at(start)), ends=ts(at(end)), reason="test", **kw)


def twin_of(e, settings=None):
    """A second Lambda sharing the same store and ticket system."""
    return Engine(e.store, e.tickets, e.router, e.topology, settings or e.settings)


def after_next_save(e, action):
    """Run `action` (another invocation's work) right after the engine's next successful save."""
    real_save, pending = e.store.save, [action]

    def save(rec):
        real_save(rec)
        if pending:
            pending.pop()()

    e.store.save = save


def failing_saves(e, fingerprint, times):
    """The next `times` saves of `fingerprint` lose a race."""
    real_save, left = e.store.save, [times]

    def save(rec):
        if rec.fingerprint == fingerprint and left[0] > 0:
            left[0] -= 1
            raise Conflict(rec.fingerprint)
        real_save(rec)

    e.store.save = save


# ---------------------------------------------------------------- outcomes


def test_outcome_text():
    assert str(Outcome("pending", "fp")) == "pending fp"
    assert str(Outcome("opened", "fp", 7, "sev3")) == "opened #7 fp sev3"


def test_lifecycle_outcomes_are_exact(make):
    e = make()
    assert e.on_alert(alert(), at(0)) == Outcome("pending", "DeviceDown-lone")
    assert e.on_alert(alert(), at(10)) == Outcome("deduplicated", "DeviceDown-lone")
    assert e.store.get("DeviceDown-lone").last_seen == ts(at(10))
    assert e.sweep(at(120)) == [Outcome("opened", "DeviceDown-lone", 1, "sev3")]
    assert e.on_alert(alert(status="resolved"), at(200)) == Outcome("resolving", "DeviceDown-lone", 1)
    assert e.on_alert(alert(status="resolved"), at(210)) == Outcome("deduplicated", "DeviceDown-lone", 1)
    assert e.on_alert(alert(), at(220)) == Outcome("refired", "DeviceDown-lone", 1, "flap 1")
    rec = e.store.get("DeviceDown-lone")
    assert (rec.state, rec.resolved_at, rec.last_seen) == ("open", None, ts(at(220)))
    assert e.on_alert(alert(), at(230)) == Outcome("deduplicated", "DeviceDown-lone", 1)


def test_ignored_stale_and_absorbed_outcomes(make):
    e = make()
    assert e.on_alert(alert(status="resolved", starts_at=STARTS), at(0)) == Outcome(
        "ignored", "DeviceDown-lone", detail="never seen firing"
    )
    assert e.on_alert(alert(starts_at=STARTS), at(5)) == Outcome(
        "stale", "DeviceDown-lone", detail="firing for an episode that already resolved"
    )
    e.on_alert(alert("fw"), at(0))
    assert e.on_alert(alert("fw", status="resolved"), at(30)) == Outcome("absorbed", "DeviceDown-fw")


def test_unparseable_start_times_are_never_stale(make):
    e = make()
    e.on_alert(alert(status="resolved", starts_at="yesterday"), at(0))
    assert e.on_alert(alert(starts_at="yesterday"), at(5)).action == "pending"


def test_suppressed_outcomes_name_the_window(make):
    e = make()
    e.store.put_suppression(window(covered=["vpn"]))
    assert e.on_alert(alert("vpn"), at(10)) == Outcome("suppressed", "DeviceDown-vpn", detail="by maintenance w1")
    # A window created after an alert started covers it when it would have opened.
    e.on_alert(alert("fw"), at(0))
    e.store.put_suppression(Suppression("w2", ts(at(30)), ts(at(900)), "test", covered=["fw"]))
    assert e.sweep(at(120)) == [Outcome("suppressed", "DeviceDown-fw", detail="by maintenance w2")]


def test_resolve_while_closing_is_a_duplicate_and_leaves_the_close_alone(make):
    e = make()
    e.on_alert(alert(), at(0))
    e.sweep(at(120))
    e.on_alert(alert(status="resolved"), at(200))
    rec = e.store.get("DeviceDown-lone")
    rec.state = "closing"
    e.store.save(rec)
    assert e.on_alert(alert(status="resolved"), at(510)) == Outcome("deduplicated", "DeviceDown-lone", 1)
    assert e.store.get("DeviceDown-lone").state == "closing"
    with pytest.raises(Conflict, match="^DeviceDown-lone$"):
        e.on_alert(alert(), at(511))


def test_zero_close_hold_reports_resolving_when_a_refire_beats_the_close(make):
    e = make(topology=None, open_hold=timedelta(0), close_hold=timedelta(0))
    assert e.on_alert(alert(), at(0)) == Outcome("opened", "DeviceDown-lone", 1, "sev3")
    after_next_save(e, lambda: twin_of(e).on_alert(alert(), at(1)))
    assert e.on_alert(alert(status="resolved"), at(1)) == Outcome("resolving", "DeviceDown-lone", 1)
    assert e.store.get("DeviceDown-lone").state == "open" and e.tickets.issues[1]["state"] == "open"


def test_zero_open_hold_opens_at_once_beside_an_unrelated_window(make):
    e = make(topology=None, open_hold=timedelta(0))
    e.store.put_suppression(window(match={"team": "observability"}))
    assert e.on_alert(alert(), at(0)) == Outcome("opened", "DeviceDown-lone", 1, "sev3")


# ------------------------------------------------------------ ticket text


def test_ticket_body_is_complete(make):
    e = make(topology=None)
    e.on_alert(alert(starts_at=STARTS, url="http://prom/graph"), at(0))
    e.on_alert(alert("fw"), at(0))
    e.sweep(at(120))
    footer = (
        "_Opened by alarm-to-ticket. Related alerts are added here; it closes itself once the alert "
        "has been resolved and quiet for the close hold._\n\n"
    )
    assert e.tickets.issues[2]["body"] == (
        "**lone: DeviceDown**\n\n"
        "- **Alert:** `DeviceDown`\n"
        f"- **Firing since:** {STARTS}\n"
        "- **Source:** [view in source](http://prom/graph)\n"
        "\n"
        "| label | value |\n|---|---|\n"
        "| `alertname` | `DeviceDown` |\n| `node` | `lone` |\n| `severity` | `minor` |\n| `team` | `network` |\n\n"
        f"{footer}"
        "<!-- fingerprint: DeviceDown-lone -->"
    )
    fw = e.tickets.issues[1]["body"]
    assert "- **Firing since:** 2026-12-05T10:00:00+00:00\n- **Source:** n/a\n\n| label |" in fw


@pytest.mark.parametrize(("leaves", "shown"), [(15, 15), (16, 15)])
def test_blast_radius_lists_at_most_fifteen_dependents(make, leaves, shown):
    names = [f"n{i:02}" for i in range(leaves)]
    topo = from_dict({"nodes": {"hub": {}, **{n: {"requires": ["hub"]} for n in names}}})
    e = make(topology=topo)
    e.on_alert(alert("hub"), at(0))
    e.sweep(at(120))
    (line,) = [x for x in e.tickets.issues[1]["body"].splitlines() if x.startswith("- **Blast radius:**")]
    listed = ", ".join(f"`{n}`" for n in names[:shown]) + (" ..." if leaves > shown else "")
    assert line.endswith(f"; {leaves} dependent node(s) {listed}")


def test_ticket_is_assigned_per_route(make):
    class Assigned(RecordingTickets):
        def open(self, title, body, labels, assignees):
            number = super().open(title, body, labels, assignees)
            self.issues[number]["assignees"] = assignees
            return number

    e = make(router=Router({"default": {"labels": ["ops"], "assignees": ["alice"]}}))
    e.tickets = Assigned()
    e.on_alert(alert(), at(0))
    e.sweep(at(120))
    issue = e.tickets.issues[1]
    assert (issue["title"], issue["labels"], issue["assignees"]) == (
        "[SEV3] lone: DeviceDown",
        ["ops", "sev3"],
        ["alice"],
    )


# ---------------------------------------------------------------- folding


def test_child_folds_past_a_pending_middle_node_into_the_open_root(make):
    e = make()
    e.on_alert(alert("fw"), at(0))
    e.sweep(at(120))  # #1
    e.on_alert(alert("aps", name="ApDown"), at(130))
    e.on_alert(alert("vpn", name="PathDown"), at(200))  # between fw and aps, still in its hold
    assert e.sweep(at(250)) == [Outcome("folded", "ApDown-aps", 1, "into fw")]
    assert e.tickets.issues[1]["comments"] == [
        "Also down: `ApDown` on `aps` (explained by `fw`). Not ticketed separately."
    ]


def test_child_resolving_reports_the_parent_ticket(make):
    e = make()
    e.on_alert(alert("fw"), at(0))
    e.sweep(at(120))
    e.on_alert(alert("aps", name="ApDown"), at(130))
    e.sweep(at(250))
    assert e.on_alert(alert("aps", name="ApDown", status="resolved"), at(300)) == Outcome(
        "child-resolved", "ApDown-aps", 1
    )


def test_child_resolving_after_its_parent_closed(make):
    e = make()
    e.on_alert(alert("fw"), at(0))
    e.sweep(at(120))
    e.on_alert(alert("aps", name="ApDown"), at(130))
    e.sweep(at(250))
    e.on_alert(alert("fw", status="resolved"), at(300))
    assert [o.action for o in e.sweep(at(600))] == ["closed"]  # the child is still folded
    assert e.on_alert(alert("aps", name="ApDown", status="resolved"), at(610)) == Outcome(
        "child-resolved", "ApDown-aps"
    )


def test_resolving_upstream_ticket_does_not_absorb_a_new_child(make):
    e = make()
    e.on_alert(alert("fw"), at(0))
    e.sweep(at(120))  # #1
    e.on_alert(alert("fw", status="resolved"), at(200))  # in its close hold
    e.on_alert(alert("aps", name="ApDown"), at(210))
    assert e.sweep(at(330)) == [Outcome("opened", "ApDown-aps", 2, "sev2")]
    assert e.tickets.issues[1]["comments"] == []


def test_pending_upstream_cannot_absorb_an_alert_opened_without_a_hold(make):
    e = make()
    e.on_alert(alert("fw"), at(0))  # pending, no ticket yet
    instant = twin_of(e, Settings(timedelta(0), CLOSE))
    assert instant.on_alert(alert("aps", name="ApDown"), at(10)) == Outcome("opened", "ApDown-aps", 1, "sev2")


# ------------------------------------------------------------- tombstones


def test_tombstones_record_the_episode_start_and_when(make):
    e = make()
    e.on_alert(alert(status="resolved", starts_at=STARTS), at(0))  # never seen
    assert (e.store.tombstones["DeviceDown-lone"], e.store.tombstoned_at["DeviceDown-lone"]) == (STARTS, at(0))

    e.on_alert(alert("fw"), at(0))  # no start time on the firing...
    e.on_alert(alert("fw", status="resolved", starts_at=STARTS), at(30))  # ...but the resolve has one
    assert (e.store.tombstones["DeviceDown-fw"], e.store.tombstoned_at["DeviceDown-fw"]) == (STARTS, at(30))


def test_folded_child_leaves_a_tombstone(make):
    e = make()
    e.on_alert(alert("fw"), at(0))
    e.sweep(at(120))
    e.on_alert(alert("aps", name="ApDown"), at(130))
    e.sweep(at(250))
    e.on_alert(alert("aps", name="ApDown", status="resolved", starts_at=STARTS), at(300))
    assert (e.store.tombstones["ApDown-aps"], e.store.tombstoned_at["ApDown-aps"]) == (STARTS, at(300))


def test_closing_a_ticket_leaves_a_tombstone(make):
    e = make()
    e.on_alert(alert(starts_at=STARTS), at(0))
    e.sweep(at(120))
    e.on_alert(alert(status="resolved"), at(200))  # resolve without a start time
    assert e.sweep(at(500)) == [Outcome("closed", "DeviceDown-lone", 1)]
    assert (e.store.tombstones["DeviceDown-lone"], e.store.tombstoned_at["DeviceDown-lone"]) == (STARTS, at(500))


# ------------------------------------------------------ races and failures


def test_resolve_during_open_reports_absorbed_and_closes_the_ticket(make):
    e = make()
    e.on_alert(alert(), at(0))
    real_save, pending = e.store.save, [lambda: e.store.delete(e.store.get("DeviceDown-lone"))]

    def save(rec):
        if pending:
            pending.pop()()
        real_save(rec)

    e.store.save = save
    assert e.sweep(at(120)) == [Outcome("absorbed", "DeviceDown-lone", 1, "resolved while its ticket was being opened")]
    assert e.tickets.issues[1]["comments"] == [
        "Resolved at 2026-12-05T10:02:00+00:00 while this ticket was being opened."
    ]


@pytest.mark.parametrize(("conflicts", "opened"), [(2, True), (3, False)])
def test_recording_a_new_ticket_gives_up_after_three_conflicts(make, conflicts, opened):
    e = make()
    e.on_alert(alert(), at(0))
    failing_saves(e, "DeviceDown-lone", conflicts)
    assert [o.action for o in e.sweep(at(120))] == (["opened"] if opened else [])
    flagged = ["State update kept conflicting; this ticket may be a duplicate."]
    assert e.tickets.issues[1]["comments"] == ([] if opened else flagged)


def test_persistent_conflict_without_a_hold_names_the_alert(make):
    e = make(open_hold=timedelta(0))
    failing_saves(e, "DeviceDown-lone", 99)
    with pytest.raises(Conflict, match="^DeviceDown-lone$"):
        e.on_alert(alert(), at(0))


def test_conflict_on_one_record_is_logged_and_the_sweep_goes_on(make, caplog):
    caplog.set_level(logging.INFO, logger=LOGGER)
    e = make()
    for node in ("fw", "lan"):
        e.on_alert(alert(node), at(0))
    e.sweep(at(120))
    for node in ("fw", "lan"):
        e.on_alert(alert(node, status="resolved"), at(200))
    failing_saves(e, "DeviceDown-fw", 1)
    assert e.sweep(at(500)) == [Outcome("closed", "DeviceDown-lan", 2)]
    assert "conflict on DeviceDown-fw; next sweep will retry" in caplog.messages


def test_error_outcome_and_log_identify_the_record(make, caplog):
    e = make()
    e.on_alert(alert(), at(0))
    e.sweep(at(120))
    e.on_alert(alert(status="resolved"), at(200))
    e.tickets = FlakyTickets(e.tickets.issues, broken={1})
    assert e.sweep(at(500)) == [Outcome("error", "DeviceDown-lone", 1, "ConnectionError: GitHub 502")]
    (rec,) = [r for r in caplog.records if r.getMessage() == "sweep failed on DeviceDown-lone"]
    assert rec.exc_info[0] is ConnectionError


def test_deleted_issue_on_close_is_logged(make, caplog):
    caplog.set_level(logging.INFO, logger=LOGGER)
    e = make()
    e.on_alert(alert(), at(0))
    e.sweep(at(120))
    e.on_alert(alert(status="resolved"), at(200))
    e.tickets = FlakyTickets(e.tickets.issues, gone={1})
    assert e.sweep(at(500)) == [Outcome("closed", "DeviceDown-lone", 1)]
    assert "#1 is gone; dropping DeviceDown-lone" in caplog.messages


def test_failed_link_to_root_is_logged_with_its_traceback(make, caplog):
    e = make()
    e.on_alert(alert("aps", name="ApDown"), at(0))
    e.sweep(at(120))  # #1
    e.tickets = FlakyTickets(e.tickets.issues, broken={1})
    e.on_alert(alert("fw"), at(130))
    assert e.sweep(at(250)) == [Outcome("opened", "DeviceDown-fw", 2, "sev2")]
    (rec,) = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert rec.getMessage() == "could not link #1 to #2" and rec.exc_info[0] is ConnectionError


def test_sweep_budget_is_spent_at_exactly_the_limit(make):
    e = make(sweep_budget=timedelta(seconds=10))
    ticks = iter([0, 10, 10, 10, 10])
    e.clock = lambda: next(ticks)
    for node in ("lone", "lan", "fw"):
        e.on_alert(alert(node), at(0))
    assert e.sweep(at(120)) == [Outcome("out-of-time", "-", detail="3 left for the next sweep")]


def test_a_sweep_reads_the_table_once(make):
    e = make()
    e.store.put_suppression(window(match={"team": "observability"}))
    for node in ("fw", "vpn", "aps", "lone"):
        e.on_alert(alert(node), at(0))
    e.store.scans.update(active=0, suppressions=0)
    assert sorted(o.action for o in e.sweep(at(120))) == ["folded", "folded", "opened", "opened"]
    assert e.store.scans == {"active": 1, "suppressions": 1}


# ------------------------------------------------------------- episodes

EARLIER, LATER = "2026-12-05T09:00:00Z", "2026-12-05T09:30:00Z"


def test_a_resolve_from_an_earlier_episode_is_stale_and_changes_nothing(make):
    e = make()
    e.on_alert(alert(starts_at=LATER), at(0))
    assert e.on_alert(alert(status="resolved", starts_at=EARLIER), at(10)) == Outcome(
        "stale", "DeviceDown-lone", None, "resolve for an earlier episode"
    )
    e.sweep(at(120))
    assert e.on_alert(alert(status="resolved", starts_at=EARLIER), at(130)) == Outcome(
        "stale", "DeviceDown-lone", 1, "resolve for an earlier episode"
    )
    rec = e.store.get("DeviceDown-lone")
    assert (rec.state, rec.starts_at, rec.version) == ("open", LATER, 2)
    assert e.store.tombstones == {}


@pytest.mark.parametrize(
    ("firing", "resolve"),
    [
        (LATER, LATER),  # same episode
        (LATER, None),  # a resolve without a start time is never stale
        (None, EARLIER),  # nor is one for a record without a start time
        (LATER, "yesterday"),  # nor an unparseable one
        ("yesterday", EARLIER),
    ],
)
def test_resolves_that_are_not_from_an_earlier_episode_are_applied(make, firing, resolve):
    e = make()
    e.on_alert(alert(starts_at=firing), at(0))
    assert e.on_alert(alert(status="resolved", starts_at=resolve), at(10)).action == "absorbed"


@pytest.mark.parametrize(
    ("first", "then", "kept"),
    [
        (EARLIER, LATER, LATER),  # a re-fire moves the record on to the new episode
        (LATER, EARLIER, LATER),  # a late firing from an earlier episode doesn't move it back
        (LATER, None, LATER),
        (None, LATER, LATER),  # a record that had no start time takes the first one it sees
        (None, None, None),
        (LATER, "yesterday", LATER),
        ("yesterday", LATER, "yesterday"),  # nothing to compare against: keep what we have
    ],
)
def test_firings_track_the_latest_episode(make, first, then, kept):
    e = make()
    e.on_alert(alert(starts_at=first), at(0))
    assert e.on_alert(alert(starts_at=then), at(10)).action == "deduplicated"
    assert e.store.get("DeviceDown-lone").starts_at == kept


def test_a_refire_starts_the_episode_its_ticket_closes_with(make):
    e = make()
    e.on_alert(alert(starts_at=EARLIER), at(0))
    e.sweep(at(120))
    e.on_alert(alert(status="resolved", starts_at=EARLIER), at(200))
    assert e.on_alert(alert(starts_at=LATER), at(210)).action == "refired"
    assert e.store.get("DeviceDown-lone").starts_at == LATER
    e.on_alert(alert(status="resolved"), at(220))
    e.sweep(at(520))
    assert e.store.tombstones == {"DeviceDown-lone": LATER}


def test_a_resolve_whose_firing_never_arrived_moves_the_record_on(make):
    e = make()
    e.on_alert(alert(starts_at=EARLIER), at(0))
    e.sweep(at(120))
    # Episode 1's resolve and episode 2's firing were both lost; episode 2's resolve arrives.
    assert e.on_alert(alert(status="resolved", starts_at=LATER), at(200)).action == "resolving"
    assert e.store.get("DeviceDown-lone").starts_at == LATER
    e.sweep(at(500))
    assert e.store.tombstones == {"DeviceDown-lone": LATER}
    assert e.on_alert(alert(starts_at=LATER), at(510)).action == "stale"


def test_an_unparseable_firing_is_not_stale_against_a_real_tombstone(make):
    e = make()
    e.on_alert(alert(status="resolved", starts_at=LATER), at(0))
    assert e.on_alert(alert(starts_at="yesterday"), at(5)).action == "pending"


# ------------------------------------------------------------- folding races


def test_a_fold_that_conflicts_is_reapplied_exactly(make):
    e = make()
    e.on_alert(alert("fw"), at(0))
    e.sweep(at(120))
    e.on_alert(alert("aps", name="ApDown"), at(130))
    failing_saves(e, "ApDown-aps", 2)
    assert e.sweep(at(250)) == [Outcome("folded", "ApDown-aps", 1, "into fw")]
    rec = e.store.get("ApDown-aps")
    assert (rec.state, rec.parent, rec.parent_issue, rec.pending_since, rec.issue) == (
        "folded",
        "DeviceDown-fw",
        1,
        None,
        None,
    )
    assert e.tickets.issues[1]["comments"] == [
        "Also down: `ApDown` on `aps` (explained by `fw`). Not ticketed separately."
    ]


def test_a_child_resolved_while_being_folded_is_reported_recovered(make):
    e = make()
    e.on_alert(alert("fw"), at(0))
    e.sweep(at(120))
    e.on_alert(alert("aps", name="ApDown"), at(130))
    real_save, pending = e.store.save, [lambda: twin_of(e).on_alert(alert("aps", "resolved", "ApDown"), at(249))]

    def save(rec):
        if pending:
            pending.pop()()
        real_save(rec)

    e.store.save = save
    assert e.sweep(at(250)) == [Outcome("absorbed", "ApDown-aps", 1, "resolved while it was being folded")]
    assert e.tickets.issues[1]["comments"] == [
        "Also down: `ApDown` on `aps` (explained by `fw`). Not ticketed separately.",
        "Recovered: `ApDown` on `aps` at 2026-12-05T10:04:10+00:00.",
    ]
    assert [r.fingerprint for r in e.store.active()] == ["DeviceDown-fw"]


def test_a_fold_that_keeps_conflicting_is_retried_by_the_next_sweep(make):
    e = make()
    e.on_alert(alert("fw"), at(0))
    e.sweep(at(120))
    e.on_alert(alert("aps", name="ApDown"), at(130))
    failing_saves(e, "ApDown-aps", 3)
    assert e.sweep(at(250)) == []
    assert e.store.get("ApDown-aps").state == "pending"
    assert [o.action for o in e.sweep(at(310))] == ["folded"]  # at-least-once: the comment is repeated
    assert len(e.tickets.issues[1]["comments"]) == 2


# ------------------------------------------------------------- linking budget


def two_tickets_then_their_root(e):
    """aps (#1) and lan (#2) have tickets; core, upstream of both, is pending."""
    e.on_alert(alert("aps", name="ApDown"), at(0))
    e.sweep(at(120))
    e.on_alert(alert("lan"), at(130))
    e.sweep(at(250))
    e.on_alert(alert("core"), at(260))


def test_links_are_posted_until_the_budget_runs_out(make, caplog):
    e = make(sweep_budget=timedelta(seconds=10))
    two_tickets_then_their_root(e)
    ticks = iter([0, 0, 9, 10])  # sweep start, before the step, before each link
    e.clock = lambda: next(ticks)
    assert e.sweep(at(380)) == [Outcome("opened", "DeviceDown-core", 3, "sev1")]
    assert e.tickets.issues[1]["comments"] == ["Likely caused by #3 (`core` is upstream)."]
    assert e.tickets.issues[2]["comments"] == []
    assert [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING] == [
        "sweep out of time: not linking #2 or later tickets to #3"
    ]


def test_the_budget_ends_with_its_sweep(make):
    e = make(sweep_budget=timedelta(seconds=10))
    two_tickets_then_their_root(e)
    ticks = iter([0, 10])
    e.clock = lambda: next(ticks)
    assert [o.action for o in e.sweep(at(380))] == ["out-of-time"]
    # Long after that sweep, the root opens without a hold: outside a sweep there is no budget.
    e.clock = lambda: 1e9
    e.settings = Settings(timedelta(0), CLOSE, sweep_budget=timedelta(seconds=10))
    e.store.delete(e.store.get("DeviceDown-core"))
    assert e.on_alert(alert("core"), at(390)).action == "opened"
    assert e.tickets.issues[2]["comments"] == ["Likely caused by #3 (`core` is upstream)."]


def test_opening_clears_the_hold_and_any_old_parent(make):
    e = make()
    e.on_alert(alert("lone"), at(0))
    e.on_alert(alert("fw"), at(0))
    e.on_alert(alert("aps", name="ApDown"), at(0))
    e.sweep(at(120))  # lone #1, fw #2, aps folded into #2
    e.on_alert(alert("fw", status="resolved"), at(200))
    e.sweep(at(500))  # #2 closes, so aps gets its own ticket next sweep
    assert [o.action for o in e.sweep(at(560))] == ["opened"]
    for fp in ("DeviceDown-lone", "ApDown-aps"):
        rec = e.store.get(fp)
        assert (rec.state, rec.pending_since, rec.parent, rec.parent_issue) == ("open", None, None, None), fp
