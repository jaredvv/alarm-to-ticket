"""The recorded storm is the regression test for the engine as a whole."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from blast_radius import load

from alarm_to_ticket.alerts import Alert, fingerprint
from alarm_to_ticket.engine import Outcome, Settings
from alarm_to_ticket.replay import Event, RecordingTickets, compare, load_events, main, run

EXAMPLES = Path(__file__).resolve().parent.parent / "examples"


def test_storm_replay_numbers():
    events = load_events(EXAMPLES / "storm.jsonl")
    base, new = compare(events, load(EXAMPLES / "topology.yml"))
    assert len(base.tickets.issues) == 37
    assert [i["title"] for i in new.tickets.issues.values()] == [
        "[SEV1] br1-fw: DeviceDown",
        "[SEV2] hub-access-3: DeviceDown",
        "[SEV2] br1-core: DeviceDown",
        "[SEV2] hub-power-a: PowerFeedLost",
        "[SEV3] hub-oob-lte: CircuitDown",
    ]
    assert {k: new.actions[k] for k in ("absorbed", "folded", "suppressed", "refired")} == {
        "absorbed": 8,
        "folded": 17,
        "suppressed": 10,
        "refired": 2,
    }
    # Everything that recovered was closed; nothing left half-done.
    assert [i["state"] for i in new.tickets.issues.values()] == ["closed", "closed", "closed", "closed", "open"]


def test_cli_prints_report(capsys):
    assert main([str(EXAMPLES / "storm.jsonl"), "--topology", str(EXAMPLES / "topology.yml")]) == 0
    out = capsys.readouterr().out
    assert "37 tickets" in out and "5 tickets  (86% fewer)" in out


def test_readme_shows_the_real_cli_output(capsys):
    """The README's replay block is the CLI's exact output, so the headline numbers can't drift."""
    readme = (EXAMPLES.parent / "README.md").read_text(encoding="utf-8")
    cmd = "$ alarm-replay examples/storm.jsonl --topology examples/topology.yml\n"
    shown = readme.split(cmd, 1)[1].split("```", 1)[0]
    main([str(EXAMPLES / "storm.jsonl"), "--topology", str(EXAMPLES / "topology.yml")])
    assert capsys.readouterr().out == shown


def test_cli_holds_reach_the_engine(monkeypatch, capsys):
    """--open-hold/--close-hold default to the engine's own 120 s / 300 s and are passed through."""
    import alarm_to_ticket.replay as replay

    seen = []
    monkeypatch.setattr(replay, "compare", lambda events, topology, settings: seen.append(settings) or (None, None))
    monkeypatch.setattr(replay, "report", lambda *a: "")
    main([str(EXAMPLES / "storm.jsonl")])
    main([str(EXAMPLES / "storm.jsonl"), "--open-hold", "30", "--close-hold", "45"])
    assert seen == [Settings(), Settings(timedelta(seconds=30), timedelta(seconds=45))]


def _write(tmp_path, *lines):
    p = tmp_path / "events.jsonl"
    p.write_text("\n".join(lines) + "\n")
    return p


ALERT = '{"at": "%s", "alert": {"status": "%s", "labels": {"alertname": "DeviceDown", "node": "fw"}%s}}'


def test_load_events_reads_every_field_and_sorts(tmp_path):
    path = _write(
        tmp_path,
        ALERT % ("2026-03-02T09:05:00+00:00", "resolved", ', "fingerprint": "fp1", "startsAt": "2026-03-02T08:59:00Z"'),
        "",
        ALERT % ("2026-03-02T09:00:00+00:00", "firing", ', "annotations": {"summary": "fw down"}'),
        '{"at": "2026-03-02T09:01:00+00:00", "maintenance": {"nodes": ["fw"], "duration_minutes": 5}}',
    )
    first, maint, last = load_events(path)
    a = first.alert
    assert (a.status, a.alertname, a.annotations, a.starts_at) == ("firing", "DeviceDown", {"summary": "fw down"}, None)
    assert a.fingerprint == fingerprint({"alertname": "DeviceDown", "node": "fw"})
    assert maint.maintenance == {"nodes": ["fw"], "duration_minutes": 5} and maint.alert is None
    b = last.alert
    assert (b.fingerprint, b.annotations, b.starts_at) == ("fp1", {}, "2026-03-02T08:59:00Z")


def test_load_events_names_the_bad_line(tmp_path):
    path = _write(tmp_path, ALERT % ("2026-03-02T09:00:00+00:00", "firing", ""), "", '{"at": "2026-03-02T09:01:00"}')
    with pytest.raises(ValueError, match=r"^line 3: expected 'alert' or 'maintenance'$"):
        load_events(path)


class SpyEngine:
    """Records when the replay sweeps and delivers, against the engine's default holds."""

    def __init__(self):
        self.settings, self.tickets, self.calls = Settings(), RecordingTickets(), []

    def sweep(self, now):
        self.calls.append(("sweep", now))
        return []

    def on_alert(self, alert, now):
        self.calls.append(("alert", now))
        return Outcome("absorbed", alert.fingerprint)


def test_run_sweeps_every_minute_until_all_holds_expire():
    t0 = datetime(2026, 3, 2, 9, 0, tzinfo=UTC)
    a = Alert("fp", "firing", "DeviceDown", {}, {})
    spy = SpyEngine()
    result = run([Event(t0, a), Event(t0 + timedelta(seconds=120), a)], spy)
    sweeps = [t for kind, t in spy.calls if kind == "sweep"]
    # A sweep due at the same instant as an event runs first; the last event is followed by
    # open hold (120 s) + close hold (300 s) + two more sweeps.
    assert spy.calls[:4] == [
        ("alert", t0),
        ("sweep", t0 + timedelta(seconds=60)),
        ("sweep", t0 + timedelta(seconds=120)),
        ("alert", t0 + timedelta(seconds=120)),
    ]
    assert sweeps[-1] == t0 + timedelta(seconds=120 + 120 + 300 + 120)
    assert len(sweeps) == 11
    assert result.tickets is spy.tickets and result.actions == {"absorbed": 2}


def test_run_of_nothing_is_empty():
    spy = SpyEngine()
    result = run([], spy)
    assert result.tickets is spy.tickets and result.actions == {} and spy.calls == []


def test_recording_tickets_add_labels_once():
    t = RecordingTickets()
    n = t.open("t", "b", ["alert"], [])
    t.add_labels(n, ["flapping", "alert"])
    assert t.issues[n]["labels"] == ["alert", "flapping"]
