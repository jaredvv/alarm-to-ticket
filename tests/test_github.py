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
