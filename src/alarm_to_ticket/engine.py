"""The ticket lifecycle, as a pure state machine.

Inputs are alerts (firing/resolved) and the passage of time (`sweep`). Outputs
are calls on a TicketSystem. Time is always passed in, so the same code runs
in Lambda, in the replay harness against a recorded day, and in tests.

    firing ──> pending ──(open hold passes, sweep)──> open ──resolved──> resolving ──(close hold)──> closing ──> closed
                 │  └─(resolved during hold)──> absorbed, no ticket          ▲   └─(re-fires)──> open, flap +1
                 ├─(maintenance window matches)──> suppressed ──(window ends, still firing)──> open
                 └─(a node upstream already has an open ticket)──> folded into that ticket

* Open hold: brief blips never become tickets, and alerts from one failure
  that arrive a few seconds apart are all present before anything is opened.
* Close hold: a resolve that is followed by a re-fire keeps the same ticket
  (labelled `flapping` after a few) instead of closing and opening a new one.
* Folding: with a topology, an alert whose node is down *because* an upstream
  node with an open ticket failed is added to that ticket, not opened as its
  own (blast_radius.explain decides). Pending alerts are activated parents
  first, so arrival order doesn't matter.
* Maintenance: checked when an alert arrives *and* again when it is about to
  become a ticket, so a window created after an alert started still covers it.

Concurrency: the ticketer (on_alert) and the sweeper can act on the same record
at once. Every write and delete is conditional on the version that was read, so
the loser gets Conflict and retries against fresh state. When a resolved alert's
record is deleted, a short-lived tombstone remembers when that alert started, so
a firing for the same episode that arrives late (a retry, or out of order) is
recognised and ignored instead of opening a ticket that would never close.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from functools import cached_property

from .alerts import Alert
from .github import TicketGone, TicketSystem
from .routing import Router
from .store import Conflict, Record, Store, Suppression, parse_ts, ts

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Settings:
    open_hold: timedelta = timedelta(seconds=120)
    close_hold: timedelta = timedelta(seconds=300)
    flap_threshold: int = 3  # re-fires within the close hold before the ticket is labelled flapping
    # Stop starting new work after this long, so the sweeper never times out between
    # opening a ticket and recording it. Whatever is left is picked up by the next sweep.
    sweep_budget: timedelta | None = None


@dataclass
class Outcome:
    action: str
    fingerprint: str
    issue: int | None = None
    detail: str = ""

    def __str__(self) -> str:
        issue = f" #{self.issue}" if self.issue else ""
        return f"{self.action}{issue} {self.fingerprint} {self.detail}".strip()


@dataclass
class Engine:
    store: Store
    tickets: TicketSystem
    router: Router
    topology: object | None = None  # blast_radius.Topology, optional
    settings: Settings = field(default_factory=Settings)
    clock: Callable[[], float] = time.monotonic  # only for the sweep budget

    # Snapshot of records and windows taken at the start of a sweep, so each record
    # doesn't rescan the table. None outside a sweep.
    _records: dict[str, Record] | None = field(default=None, init=False, repr=False)
    _windows: list[Suppression] | None = field(default=None, init=False, repr=False)

    # ------------------------------------------------------------- alerts

    def on_alert(self, alert: Alert, now: datetime) -> Outcome:
        if alert.status == "firing":
            return self._firing(alert, now)
        return self._resolved(alert, now)

    def _firing(self, alert: Alert, now: datetime) -> Outcome:
        rec = self.store.get(alert.fingerprint)
        if rec is None:
            if self._stale(alert):
                return Outcome("stale", alert.fingerprint, detail="firing for an episode that already resolved")
            rec = Record(
                fingerprint=alert.fingerprint,
                alertname=alert.alertname,
                labels=dict(alert.labels),
                state="pending",
                first_seen=ts(now),
                last_seen=ts(now),
                pending_since=ts(now),
                summary=alert.summary,
                starts_at=alert.starts_at,
                generator_url=alert.generator_url,
            )
            window = self._suppressed_by(rec.labels, now)
            if window:
                rec.state = "suppressed"
            if not self.store.create(rec):
                return self._firing(alert, now)  # lost a race with another invocation: treat as existing
            if window:
                return Outcome("suppressed", rec.fingerprint, detail=f"by maintenance {window}")
            if self.settings.open_hold <= timedelta(0):
                return self._activate(rec, now)
            return Outcome("pending", rec.fingerprint)

        if rec.state == "closing":
            # The sweeper is closing this ticket right now. Retry once it's done; this
            # firing then starts a new episode (the close hold has already passed).
            raise Conflict(rec.fingerprint)

        rec.last_seen = ts(now)
        rec.occurrences += 1
        if rec.state == "resolving":
            rec.flaps += 1
            rec.resolved_at = None
            rec.state = "open"
            if rec.issue:
                # Ticket calls before the save: if one fails, the whole event is retried
                # (at worst a repeated comment) rather than the label being skipped for good.
                self.tickets.comment(rec.issue, f"Fired again at {ts(now)} (flap {rec.flaps}).")
                if rec.flaps == self.settings.flap_threshold:
                    self.tickets.add_labels(rec.issue, ["flapping"])
            self.store.save(rec)
            return Outcome("refired", rec.fingerprint, rec.issue, f"flap {rec.flaps}")
        self.store.save(rec)
        return Outcome("deduplicated", rec.fingerprint, rec.issue)

    def _resolved(self, alert: Alert, now: datetime) -> Outcome:
        rec = self.store.get(alert.fingerprint)
        if rec is None:
            if alert.starts_at:
                # Remember it, in case this episode's firing is still on its way.
                self.store.put_tombstone(alert.fingerprint, alert.starts_at, now)
            return Outcome("ignored", alert.fingerprint, detail="never seen firing")
        if rec.state in ("resolving", "closing"):
            return Outcome("deduplicated", rec.fingerprint, rec.issue)
        if rec.state in ("pending", "suppressed"):
            self._retire(rec, now, alert.starts_at)
            action = "absorbed" if rec.state == "pending" else "resolved-in-maintenance"
            return Outcome(action, rec.fingerprint)
        if rec.state == "folded":
            parent = self.store.get(rec.parent)  # a folded record always has a parent
            self._retire(rec, now, alert.starts_at)
            if parent and parent.issue:
                try:
                    self.tickets.comment(parent.issue, f"Recovered: `{rec.alertname}` on `{rec.node}` at {ts(now)}.")
                except TicketGone:
                    pass
            return Outcome("child-resolved", rec.fingerprint, parent.issue if parent else None)
        # open
        rec.state = "resolving"
        rec.resolved_at = ts(now)
        self.store.save(rec)
        # Equivalent for any positive bound (_close re-checks the hold); this only skips a needless read.
        if self.settings.close_hold <= timedelta(0):  # pragma: no mutate
            return self._close(rec, now) or Outcome("resolving", rec.fingerprint, rec.issue)
        return Outcome("resolving", rec.fingerprint, rec.issue)

    # --------------------------------------------------------------- time

    def sweep(self, now: datetime) -> list[Outcome]:
        """Advance timers. Run every minute or so.

        Each record is handled on its own: a failure on one (a deleted issue, a GitHub
        error) is reported as an "error" outcome and never stops the others.
        """
        started = self.clock()
        outcomes: list[Outcome] = []
        self._records = {r.fingerprint: r for r in self.store.active()}
        self._windows = self.store.suppressions()
        try:
            closing, ready = [], []
            for rec in self._records.values():
                if rec.state == "closing" or (
                    rec.state == "resolving"
                    and now - datetime.fromisoformat(rec.resolved_at) >= self.settings.close_hold
                ):
                    closing.append(rec)
                elif rec.state == "suppressed" and not self._suppressed_by(rec.labels, now):
                    ready.append(rec)  # window over, still firing
                elif rec.state == "folded" and self._orphaned(rec):
                    ready.append(rec)  # parent ticket gone, this is still down
                elif (
                    rec.state == "pending"
                    and now - datetime.fromisoformat(rec.pending_since) >= self.settings.open_hold
                ):
                    ready.append(rec)

            # Parents first, so children activated in the same sweep fold into them.
            work = [(r, self._close) for r in closing] + [
                (r, self._activate_ready) for r in sorted(ready, key=self._topo_rank)
            ]
            for i, (rec, step) in enumerate(work):
                budget = self.settings.sweep_budget
                if budget is not None and self.clock() - started >= budget.total_seconds():
                    outcomes.append(Outcome("out-of-time", "-", detail=f"{len(work) - i} left for the next sweep"))
                    break
                try:
                    outcome = step(rec, now)
                except Conflict:
                    log.info("conflict on %s; next sweep will retry", rec.fingerprint)
                    continue
                except Exception as err:
                    log.exception("sweep failed on %s", rec.fingerprint)
                    outcome = Outcome("error", rec.fingerprint, rec.issue, f"{type(err).__name__}: {err}")
                if outcome:
                    outcomes.append(outcome)
        finally:
            self._records = self._windows = None
        return outcomes

    def _activate_ready(self, rec: Record, now: datetime) -> Outcome | None:
        fresh = self.store.get(rec.fingerprint)
        if fresh is None or fresh.state != rec.state:
            return None  # changed since the scan
        parent = self._find_parent(fresh, include_pending=True)
        if parent and parent.state == "pending":
            # Something upstream that explains this is still in its hold. Wait for it
            # rather than open a ticket that will turn out to be a symptom.
            return Outcome("deferred", fresh.fingerprint, detail=f"for {parent.node}")
        return self._activate(fresh, now)

    # ------------------------------------------------------------ helpers

    @cached_property
    def _positions(self) -> dict[str, int]:
        return {n: i for i, n in enumerate(self.topology.order)} if self.topology else {}

    def _topo_rank(self, rec: Record) -> tuple[int, str]:
        """Sort key: topology order (parents first); alerts without a known node last."""
        return (self._positions.get(rec.node, len(self._positions)), rec.fingerprint)  # pragma: no mutate

    def _active(self) -> list[Record]:
        return list(self._records.values()) if self._records is not None else self.store.active()

    def _remember(self, rec: Record) -> None:
        if self._records is not None:
            self._records[rec.fingerprint] = rec

    def _suppressed_by(self, labels: dict[str, str], now: datetime) -> str | None:
        windows = self._windows if self._windows is not None else self.store.suppressions()
        for s in windows:
            if s.active(now) and s.matches(labels):
                return s.id
        return None

    def _stale(self, alert: Alert) -> bool:
        """A firing whose episode already resolved: it started no later than the last resolve's start."""
        if not alert.starts_at:
            return False
        tomb = self.store.tombstone(alert.fingerprint)
        if not tomb:
            return False
        try:
            return parse_ts(alert.starts_at) <= parse_ts(tomb)
        except ValueError:
            return False

    def _retire(self, rec: Record, now: datetime, starts_at: str | None = None) -> None:
        """Delete a finished record (only if nobody changed it since we read it) and leave a tombstone."""
        self.store.delete(rec)
        if rec.starts_at or starts_at:
            self.store.put_tombstone(rec.fingerprint, rec.starts_at or starts_at, now)

    def _orphaned(self, rec: Record) -> bool:
        """A folded record whose parent's ticket is no longer the one it was folded into."""
        parent = self._records.get(rec.parent)  # only called from sweep(), which fills _records
        return parent is None or parent.issue is None or parent.issue != rec.parent_issue

    def _known_node(self, node: str | None) -> bool:
        return bool(self.topology and node and node in self.topology.nodes)

    def _find_parent(self, rec: Record, include_pending: bool = False) -> Record | None:
        """An upstream alert that explains this node being down: an open ticket, or
        (with include_pending) an alert still in its open hold."""
        if not self._known_node(rec.node):
            return None
        from blast_radius import explain

        states = {"open", "pending"} if include_pending else {"open"}
        candidates = {
            r.node: r
            for r in self._active()
            if r.state in states
            and (r.issue or r.state == "pending")
            and self._known_node(r.node)
            and r.node != rec.node
        }
        if not candidates:
            return None
        result = explain(self.topology, [*candidates, rec.node])
        root = result.explained.get(rec.node)
        return candidates.get(root)

    def _impact_weight(self, node: str | None) -> int | None:
        if not self._known_node(node):
            return None
        from blast_radius import impact

        return impact(self.topology, [node]).weight(self.topology)

    def _activate(self, rec: Record, now: datetime) -> Outcome:
        window = self._suppressed_by(rec.labels, now)
        if window:
            # A window created after this alert started still covers it.
            rec.state, rec.parent, rec.parent_issue, rec.pending_since = "suppressed", None, None, None
            self.store.save(rec)
            self._remember(rec)
            return Outcome("suppressed", rec.fingerprint, detail=f"by maintenance {window}")

        parent = self._find_parent(rec)
        if parent:
            try:
                self.tickets.comment(
                    parent.issue,
                    f"Also down: `{rec.alertname}` on `{rec.node}` (explained by `{parent.node}`). "
                    "Not ticketed separately.",
                )
            except TicketGone:
                pass  # someone deleted the parent's issue: this alert needs its own
            else:
                rec.state, rec.parent, rec.parent_issue, rec.pending_since = (
                    "folded",
                    parent.fingerprint,
                    parent.issue,
                    None,
                )
                self.store.save(rec)
                self._remember(rec)
                return Outcome("folded", rec.fingerprint, parent.issue, f"into {parent.node}")

        rec.severity = self.router.severity(rec.labels, self._impact_weight(rec.node))
        route = self.router.route(rec.labels)
        title = f"[SEV{rec.severity}] {rec.summary or rec.alertname}"
        number = self.tickets.open(title, self._body(rec), [*route.labels, f"sev{rec.severity}"], list(route.assignees))
        fingerprint = rec.fingerprint
        rec = self._save_opened(rec, number, now)
        if rec is None:
            return Outcome("absorbed", fingerprint, number, "resolved while its ticket was being opened")
        self._remember(rec)
        self._link_children(rec, number)
        return Outcome("opened", rec.fingerprint, number, f"sev{rec.severity}")

    def _save_opened(self, rec: Record, number: int, now: datetime, attempts: int = 3) -> Record | None:
        """Record the new ticket. The ticket already exists, so a lost write must not be dropped:
        that would leave the alert pending and the next sweep would open a duplicate. Usually the
        conflict is just a repeat notification bumping the counters, so re-apply onto fresh state."""
        for _ in range(attempts):
            rec.state, rec.issue, rec.parent, rec.parent_issue, rec.pending_since = "open", number, None, None, None
            try:
                self.store.save(rec)
                return rec
            except Conflict:
                fresh = self.store.get(rec.fingerprint)
                if fresh is None:  # resolved while we were opening: absorbed, so close what we opened
                    self.tickets.comment(number, f"Resolved at {ts(now)} while this ticket was being opened.")
                    self.tickets.close(number)
                    return None
                rec = fresh
        self.tickets.comment(number, "State update kept conflicting; this ticket may be a duplicate.")
        raise Conflict(rec.fingerprint)

    def _link_children(self, rec: Record, number: int) -> None:
        """Tickets opened earlier for nodes this failure explains get a pointer to it. Best effort."""
        if not self._known_node(rec.node):
            return
        from blast_radius import impact

        downstream = impact(self.topology, [rec.node]).collateral
        for other in self._active():
            if other.state == "open" and other.issue and other.node in downstream:
                try:
                    self.tickets.comment(other.issue, f"Likely caused by #{number} (`{rec.node}` is upstream).")
                except Exception:
                    log.warning("could not link #%s to #%s", other.issue, number, exc_info=True)

    def _close(self, rec: Record, now: datetime) -> Outcome | None:
        fresh = self.store.get(rec.fingerprint)
        if fresh is None:
            return None
        if fresh.state == "resolving":
            if now - datetime.fromisoformat(fresh.resolved_at) < self.settings.close_hold:
                return None
            # Claim it. A re-fire that lands before this wins (Conflict, so we skip it);
            # one that lands after waits until the close is done and starts a new episode.
            fresh.state = "closing"
            self.store.save(fresh)
        elif fresh.state != "closing":
            return None  # re-fired since the scan
        if fresh.issue:
            try:
                self.tickets.comment(fresh.issue, f"Resolved and quiet since {fresh.resolved_at}. Closing.")
                self.tickets.close(fresh.issue)
            except TicketGone:
                log.info("#%s is gone; dropping %s", fresh.issue, fresh.fingerprint)
        self._retire(fresh, now)
        return Outcome("closed", fresh.fingerprint, fresh.issue)

    def _body(self, rec: Record) -> str:
        rows = "\n".join(f"| `{k}` | `{v}` |" for k, v in sorted(rec.labels.items()))
        source = f"[view in source]({rec.generator_url})" if rec.generator_url else "n/a"
        impact_line = ""
        weight = self._impact_weight(rec.node)
        if weight is not None:
            from blast_radius import impact

            down = sorted(impact(self.topology, [rec.node]).collateral)
            shown = ", ".join(f"`{n}`" for n in down[:15]) + (" ..." if len(down) > 15 else "")
            impact_line = f"- **Blast radius:** weight {weight}; {len(down)} dependent node(s) {shown}\n"
        return (
            f"**{rec.summary or rec.alertname}**\n\n"
            f"- **Alert:** `{rec.alertname}`\n"
            f"- **Firing since:** {rec.starts_at or rec.first_seen}\n"
            f"- **Source:** {source}\n"
            f"{impact_line}\n"
            f"| label | value |\n|---|---|\n{rows}\n\n"
            "_Opened by alarm-to-ticket. Related alerts are added here; it closes itself once the alert "
            "has been resolved and quiet for the close hold._\n\n"
            f"<!-- fingerprint: {rec.fingerprint} -->"
        )
