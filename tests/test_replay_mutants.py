"""The replay CLI's argument handling and the report's edge cases."""

from __future__ import annotations

import re
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

import alarm_to_ticket.replay as replay
from alarm_to_ticket.alerts import Alert
from alarm_to_ticket.engine import Outcome, Settings
from alarm_to_ticket.replay import Event, RecordingTickets, Run, main, report, run

EXAMPLES = Path(__file__).resolve().parent.parent / "examples"


def test_help_shows_prog_docstring_verbatim_and_hold_defaults(monkeypatch, capsys):
    monkeypatch.setenv("COLUMNS", "100")
    with pytest.raises(SystemExit):
        main(["--help"])
    out = capsys.readouterr().out
    assert out.startswith("usage: replay [-h] [--topology TOPOLOGY]")
    # Raw description: the module docstring, including its indented example, is printed unwrapped.
    assert replay.__doc__ in out
    assert re.search(r"--open-hold OPEN_HOLD\s+seconds \(default 120\)\n", out)
    assert re.search(r"--close-hold CLOSE_HOLD\s+seconds \(default 300\)\n", out)


@pytest.fixture
def spies(monkeypatch):
    seen = {}
    monkeypatch.setattr(replay, "compare", lambda events, topology, settings: seen.update(topology=topology) or (1, 2))
    monkeypatch.setattr(replay, "report", lambda *a: "")
    monkeypatch.setattr("blast_radius.load", lambda path: seen.update(loaded=path) or "TOPOLOGY")
    return seen


def test_cli_without_topology_passes_none(spies):
    assert main([str(EXAMPLES / "storm.jsonl")]) == 0
    assert spies == {"topology": None}


def test_cli_loads_topology_from_a_path(spies):
    assert main([str(EXAMPLES / "storm.jsonl"), "--topology", "topo.yml"]) == 0
    assert spies == {"loaded": Path("topo.yml"), "topology": "TOPOLOGY"}
    assert isinstance(spies["loaded"], Path)


def test_run_of_one_event_sweeps_past_every_hold():
    t0 = datetime(2026, 3, 2, 9, 0, tzinfo=UTC)
    sweeps = []

    class Spy:
        settings, tickets = Settings(), RecordingTickets()

        def sweep(self, now):
            sweeps.append(now)
            return []

        def on_alert(self, alert, now):
            return Outcome("absorbed", alert.fingerprint)

    result = run([Event(t0, Alert("fp", "firing", "DeviceDown", {}, {}))], Spy())
    assert sweeps == [t0 + timedelta(seconds=60 * i) for i in range(1, 10)]  # 120 + 300 + 2 * 60 s
    assert result.actions == {"absorbed": 1}


def alert_event(fp: str, status: str = "firing") -> Event:
    return Event(datetime(2026, 3, 2, 9, 0, tzinfo=UTC), Alert(fp, status, "DeviceDown", {}, {}))


def test_report_with_no_baseline_tickets_says_n_a():
    events = [alert_event("a"), alert_event("a", "resolved")]
    out = report(events, Run(RecordingTickets(), Counter()), Run(RecordingTickets(), Counter({"absorbed": 1})))
    lines = out.splitlines()
    assert lines[0] == "2 alert notifications (1 firing) across 1 alerts"
    assert lines[2] == "  baseline (v1: open on fire, close on resolve):  0 tickets"
    assert lines[3] == "  engine (holds, folding, maintenance):           0 tickets  (n/a)"
    assert lines[6] == "    absorbed during open hold   1"
    assert lines[-1] == "  tickets opened:"


def test_report_marks_folded_and_flapping_tickets():
    base, new = RecordingTickets(), RecordingTickets()
    for _ in range(4):
        base.open("x", "", [], [])
    quiet = new.open("[SEV3] quiet", "", ["alert"], [])
    busy = new.open("[SEV1] busy", "", ["alert"], [])
    new.comment(busy, "Also down: leaf1")
    new.comment(busy, "Resolved")
    new.comment(busy, "Also down: leaf2")
    new.add_labels(busy, ["flapping"])
    new.close(quiet)
    flappy = new.open("[SEV2] flappy", "", ["alert", "flapping"], [])
    new.comment(flappy, "Re-fired")
    out = report([alert_event("a")], Run(base, Counter()), Run(new, Counter({"folded": 2})))
    assert "  engine (holds, folding, maintenance):           3 tickets  (25% fewer)" in out
    assert out.splitlines()[-3:] == [
        "    #1 [SEV3] quiet  (closed)",
        "    #2 [SEV1] busy  (open, 2 folded in, flapping)",
        "    #3 [SEV2] flappy  (open, flapping)",
    ]
