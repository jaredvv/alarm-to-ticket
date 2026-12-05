"""The ticket lifecycle, as a pure state machine.

Inputs are alerts (firing/resolved) and the passage of time (`sweep`). Outputs
are calls on a TicketSystem. Time is always passed in, so the same code runs
in Lambda, in the replay harness against a recorded day, and in tests.

    firing ──> pending ──(open hold passes, sweep)──> open ──resolved──> resolving ──(close hold)──> closed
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
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from functools import cached_property

from .alerts import Alert
from .github import TicketSystem
from .routing import Router
from .store import Conflict, Record, Store, ts

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Settings:
    open_hold: timedelta = timedelta(seconds=120)
    close_hold: timedelta = timedelta(seconds=300)
    flap_threshold: int = 3  # re-fires within the close hold before the ticket is labelled flapping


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

    # ------------------------------------------------------------- alerts

    def on_alert(self, alert: Alert, now: datetime) -> Outcome:
        if alert.status == "firing":
            return self._firing(alert, now)
        return self._resolved(alert, now)

    def _firing(self, alert: Alert, now: datetime) -> Outcome:
        rec = self.store.get(alert.fingerprint)
        if rec is None:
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

        rec.last_seen = ts(now)
        rec.occurrences += 1
        if rec.state == "resolving":
            rec.flaps += 1
            rec.resolved_at = None
            rec.state = "folded" if rec.parent else "open"
            self.store.save(rec)
            if rec.issue:
                self.tickets.comment(rec.issue, f"Fired again at {ts(now)} (flap {rec.flaps}).")
                if rec.flaps == self.settings.flap_threshold:
                    self.tickets.add_labels(rec.issue, ["flapping"])
            return Outcome("refired", rec.fingerprint, rec.issue, f"flap {rec.flaps}")
        self.store.save(rec)
        return Outcome("deduplicated", rec.fingerprint, rec.issue)

    def _resolved(self, alert: Alert, now: datetime) -> Outcome:
        rec = self.store.get(alert.fingerprint)
        if rec is None:
            return Outcome("ignored", alert.fingerprint, detail="never seen firing")
        if rec.state in ("pending", "suppressed"):
            self.store.delete(rec.fingerprint)
            action = "absorbed" if rec.state == "pending" else "resolved-in-maintenance"
            return Outcome(action, rec.fingerprint)
        if rec.state == "folded":
            parent = self.store.get(rec.parent) if rec.parent else None
            if parent and parent.issue:
                self.tickets.comment(parent.issue, f"Recovered: `{rec.alertname}` on `{rec.node}` at {ts(now)}.")
            self.store.delete(rec.fingerprint)
            return Outcome("child-resolved", rec.fingerprint, parent.issue if parent else None)
        if rec.state == "resolving":
            return Outcome("deduplicated", rec.fingerprint, rec.issue)
        # open
        rec.state = "resolving"
        rec.resolved_at = ts(now)
        self.store.save(rec)
        if self.settings.close_hold <= timedelta(0):
            return self._close(rec, now)
        return Outcome("resolving", rec.fingerprint, rec.issue)

    # --------------------------------------------------------------- time

    def sweep(self, now: datetime) -> list[Outcome]:
        """Advance timers. Run every minute or so."""
        outcomes: list[Outcome] = []
        records = {r.fingerprint: r for r in self.store.active()}
        ready: list[Record] = []

        for rec in records.values():
            if rec.state == "resolving" and now - datetime.fromisoformat(rec.resolved_at) >= self.settings.close_hold:
                try:
                    outcomes.append(self._close(rec, now))
                except Conflict:
                    log.info("conflict on %s; next sweep will retry", rec.fingerprint)
            elif rec.state == "suppressed" and not self._suppressed_by(rec.labels, now):
                ready.append(rec)  # window over, still firing
            elif rec.state == "folded" and rec.parent not in records:
                ready.append(rec)  # parent closed, child still down: needs its own ticket now
            elif rec.state == "pending" and now - datetime.fromisoformat(rec.pending_since) >= self.settings.open_hold:
                ready.append(rec)

        # Parents first, so children activated in the same sweep fold into them.
        for rec in sorted(ready, key=self._topo_rank):
            try:
                fresh = self.store.get(rec.fingerprint)
                if fresh is None or fresh.state != rec.state:
                    continue
                parent = self._find_parent(fresh, include_pending=True)
                if parent and parent.state == "pending":
                    # Something upstream that explains this is still in its hold. Wait for it
                    # rather than open a ticket that will turn out to be a symptom.
                    outcomes.append(Outcome("deferred", fresh.fingerprint, detail=f"for {parent.node}"))
                    continue
                outcomes.append(self._activate(fresh, now))
            except Conflict:
                log.info("conflict on %s; next sweep will retry", rec.fingerprint)
        return outcomes

    # ------------------------------------------------------------ helpers

    @cached_property
    def _positions(self) -> dict[str, int]:
        return {n: i for i, n in enumerate(self.topology.order)} if self.topology else {}

    def _topo_rank(self, rec: Record) -> tuple[int, str]:
        """Sort key: topology order (parents first); alerts without a known node last."""
        return (self._positions.get(rec.node, 1 << 30), rec.fingerprint)

    def _suppressed_by(self, labels: dict[str, str], now: datetime) -> str | None:
        for s in self.store.suppressions():
            if s.active(now) and s.matches(labels):
                return s.id
        return None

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
            for r in self.store.active()
            if r.state in states
            and (r.issue or r.state == "pending")
            and self._known_node(r.node)
            and r.node != rec.node
        }
        if not candidates:
            return None
        result = explain(self.topology, [*candidates, rec.node])
        root = result.explained.get(rec.node)
        return candidates.get(root) if root else None

    def _impact_weight(self, node: str | None) -> int | None:
        if not self._known_node(node):
            return None
        from blast_radius import impact

        return impact(self.topology, [node]).weight(self.topology)

    def _activate(self, rec: Record, now: datetime) -> Outcome:
        parent = self._find_parent(rec)
        if parent:
            rec.state, rec.parent, rec.pending_since = "folded", parent.fingerprint, None
            self.store.save(rec)
            self.tickets.comment(
                parent.issue,
                f"Also down: `{rec.alertname}` on `{rec.node}` (explained by `{parent.node}`). "
                "Not ticketed separately.",
            )
            return Outcome("folded", rec.fingerprint, parent.issue, f"into {parent.node}")

        rec.severity = self.router.severity(rec.labels, self._impact_weight(rec.node))
        route = self.router.route(rec.labels)
        title = f"[SEV{rec.severity}] {rec.summary or rec.alertname}"
        number = self.tickets.open(title, self._body(rec), [*route.labels, f"sev{rec.severity}"], list(route.assignees))
        self._save_opened(rec, number, now)
        self._link_children(rec, number)
        return Outcome("opened", rec.fingerprint, number, f"sev{rec.severity}")

    def _save_opened(self, rec: Record, number: int, now: datetime, attempts: int = 3) -> None:
        """Record the new ticket. The ticket already exists, so a lost write must not be dropped:
        that would leave the alert pending and the next sweep would open a duplicate. Usually the
        conflict is just a repeat notification bumping the counters, so re-apply onto fresh state."""
        for _ in range(attempts):
            rec.state, rec.issue, rec.parent, rec.pending_since = "open", number, None, None
            try:
                self.store.save(rec)
                return
            except Conflict:
                fresh = self.store.get(rec.fingerprint)
                if fresh is None:  # resolved while we were opening: absorbed, so close what we opened
                    self.tickets.comment(number, f"Resolved at {ts(now)} while this ticket was being opened.")
                    self.tickets.close(number)
                    return
                rec = fresh
        self.tickets.comment(number, "State update kept conflicting; this ticket may be a duplicate.")
        raise Conflict(rec.fingerprint)

    def _link_children(self, rec: Record, number: int) -> None:
        """Tickets opened earlier for nodes this failure explains get a pointer to it."""
        if not self._known_node(rec.node):
            return
        from blast_radius import impact

        downstream = impact(self.topology, [rec.node]).collateral
        for other in self.store.active():
            if other.state == "open" and other.issue and other.node in downstream:
                self.tickets.comment(other.issue, f"Likely caused by #{number} (`{rec.node}` is upstream).")

    def _close(self, rec: Record, now: datetime) -> Outcome:
        if rec.issue:
            self.tickets.comment(rec.issue, f"Resolved and quiet since {rec.resolved_at}. Closing.")
            self.tickets.close(rec.issue)
        self.store.delete(rec.fingerprint)
        return Outcome("closed", rec.fingerprint, rec.issue)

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
