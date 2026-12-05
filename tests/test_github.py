import io
import json

from alarm_to_ticket.github import GitHubIssues


def test_requests_are_shaped_for_the_github_api(monkeypatch):
    calls = []

    def fake_urlopen(req, timeout):
        calls.append((req.get_method(), req.full_url, dict(req.header_items()), json.loads(req.data)))
        return io.StringIO(json.dumps({"number": 42}))

    monkeypatch.setattr("urllib.request.urlopen", fake_urlopen)
    gh = GitHubIssues("example/alerts", token="t0ken")

    assert gh.open("title", "body", ["alert"], ["octocat"]) == 42
    gh.comment(42, "resolved")
    gh.close(42)
    gh.add_labels(42, ["flapping"])

    (m1, u1, h1, b1), (m2, u2, _, b2), (m3, u3, _, b3), (m4, u4, _, b4) = calls
    assert (m1, u1) == ("POST", "https://api.github.com/repos/example/alerts/issues")
    assert b1 == {"title": "title", "body": "body", "labels": ["alert"], "assignees": ["octocat"]}
    assert h1["Authorization"] == "Bearer t0ken"
    assert (m2, u2, b2) == (
        "POST",
        "https://api.github.com/repos/example/alerts/issues/42/comments",
        {"body": "resolved"},
    )
    assert (m3, u3, b3["state"]) == ("PATCH", "https://api.github.com/repos/example/alerts/issues/42", "closed")
    assert (m4, u4, b4) == (
        "POST",
        "https://api.github.com/repos/example/alerts/issues/42/labels",
        {"labels": ["flapping"]},
    )


def test_token_is_read_per_request_and_missing_issues_are_gone(monkeypatch):
    import urllib.error

    import pytest

    from alarm_to_ticket.github import TicketGone

    seen = []

    def fake_urlopen(req, timeout):
        seen.append(req.get_header("Authorization"))
        if req.full_url.endswith("/7/comments"):
            raise urllib.error.HTTPError(req.full_url, 410, "Gone", {}, None)
        if req.full_url.endswith("/8/comments"):
            raise urllib.error.HTTPError(req.full_url, 502, "Bad Gateway", {}, None)
        return io.StringIO(json.dumps({"number": 1}))

    monkeypatch.setattr("urllib.request.urlopen", fake_urlopen)
    tokens = iter(["old", "new", "new", "new"])
    gh = GitHubIssues("example/alerts", token=lambda: next(tokens))
    gh.open("t", "b", [], [])
    with pytest.raises(TicketGone):
        gh.comment(7, "x")
    with pytest.raises(urllib.error.HTTPError):  # a GitHub outage is not "gone"
        gh.comment(8, "x")
    assert seen == ["Bearer old", "Bearer new", "Bearer new"]
