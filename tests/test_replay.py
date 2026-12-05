"""The recorded storm is the regression test for the engine as a whole."""

from pathlib import Path

from blast_radius import load

from alarm_to_ticket.replay import compare, load_events, main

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
