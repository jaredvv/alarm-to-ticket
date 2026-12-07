"""Pin down Alertmanager parsing and fingerprinting exactly (mutation-testing survivors)."""

import pytest

from alarm_to_ticket.alerts import Alert, InvalidPayload, fingerprint, from_alertmanager


def test_fingerprint_is_exact_and_order_independent():
    # sha256('{"a":"1","alertname":"X","b":"2"}')[:16]: sorted keys, compact separators, 16 hex chars
    assert fingerprint({"b": "2", "alertname": "X", "a": "1"}) == "b1727b25bbd33862"
    assert fingerprint({"a": "1", "alertname": "X", "b": "2"}) == "b1727b25bbd33862"


def test_full_alert_is_parsed_field_by_field():
    raw = {
        "status": "resolved",
        "labels": {"alertname": "X", "a": "1", "b": "2"},
        "annotations": {"summary": "link down"},
        "startsAt": "2026-12-05T10:00:00Z",
        "endsAt": "2026-12-05T10:05:00Z",
        "generatorURL": "http://prometheus/graph",
        "fingerprint": "am-fp",
    }
    assert from_alertmanager({"alerts": [raw]}) == [
        Alert(
            fingerprint="am-fp",
            status="resolved",
            alertname="X",
            labels={"alertname": "X", "a": "1", "b": "2"},
            annotations={"summary": "link down"},
            starts_at="2026-12-05T10:00:00Z",
            ends_at="2026-12-05T10:05:00Z",
            generator_url="http://prometheus/graph",
            source="alertmanager",
        )
    ]


def test_minimal_alert_gets_derived_fingerprint_and_empty_defaults():
    [alert] = from_alertmanager({"alerts": [{"status": "firing", "labels": {"b": "2", "alertname": "X", "a": "1"}}]})
    assert alert.fingerprint == "b1727b25bbd33862"  # computed from the labels when Alertmanager gives none
    assert alert.annotations == {}
    assert (alert.starts_at, alert.ends_at, alert.generator_url) == (None, None, None)
    assert alert.summary == "X"


@pytest.mark.parametrize("payload", [None, [], {}, {"alerts": {}}, {"alerts": "x"}])
def test_body_without_alerts_list_is_rejected(payload):
    with pytest.raises(InvalidPayload) as err:
        from_alertmanager(payload)
    assert str(err.value) == "expected an Alertmanager webhook body with an 'alerts' list"


@pytest.mark.parametrize(
    "raw",
    [
        {"status": "firing", "labels": {"team": "net"}},  # valid status, no alertname
        {"status": "pending", "labels": {"alertname": "X"}},  # alertname, invalid status
        {"labels": {"alertname": "X"}},  # alertname, no status
        {"status": "Resolved", "labels": {"alertname": "X"}},
    ],
)
def test_alert_missing_alertname_or_valid_status_is_rejected(raw):
    with pytest.raises(InvalidPayload) as err:
        from_alertmanager({"alerts": [raw]})
    assert str(err.value) == f"alert missing alertname or valid status: {raw!r}"


@pytest.mark.parametrize(
    "raw",
    [
        "not an object",
        ["status", "firing"],
        {"status": "firing", "labels": ["alertname", "X"]},
        {"status": "firing", "labels": "alertname=X"},
        {"status": "firing", "labels": {"alertname": "X"}, "annotations": ["summary"]},
    ],
)
def test_alert_that_is_not_made_of_objects_is_rejected(raw):
    with pytest.raises(InvalidPayload) as err:
        from_alertmanager({"alerts": [raw]})
    assert str(err.value) == f"alert, its labels and its annotations must be objects: {raw!r}"


def test_empty_labels_and_annotations_are_objects_enough():
    with pytest.raises(InvalidPayload, match="^alert missing alertname"):
        from_alertmanager({"alerts": [{"status": "firing", "labels": [], "annotations": ""}]})
    [alert] = from_alertmanager({"alerts": [{"status": "firing", "labels": {"alertname": "X"}, "annotations": None}]})
    assert alert.annotations == {}


def test_both_valid_statuses_are_accepted():
    alerts = from_alertmanager(
        {"alerts": [{"status": s, "labels": {"alertname": "X"}, "fingerprint": s} for s in ("firing", "resolved")]}
    )
    assert [(a.fingerprint, a.status) for a in alerts] == [("firing", "firing"), ("resolved", "resolved")]
