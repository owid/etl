"""Tests for `etl.viz.chart.attribution`: who the charts and MDIMs the ETL pushes are credited to.

GitHub, git and the users table are stubbed, so the tests stay offline.
"""

import os
from unittest.mock import MagicMock, patch

import pytest
import requests

from etl.viz.chart import attribution
from etl.viz.chart.attribution import COMMIT_AUTHOR_ENV_VAR, commit_author_login, user_id_to_credit

# Active Grapher users by `githubUsername`, which Grapher stores in Tailscale's `<login>@github` form.
_ACTIVE_USERS = {"paarriagadap@github": 62}


@pytest.fixture(autouse=True)
def commit_author_not_looked_up_yet():
    """Start every test before the lookup, and undo what it leaves in the environment."""
    with patch.dict(os.environ):
        os.environ.pop(COMMIT_AUTHOR_ENV_VAR, None)
        yield


@pytest.fixture
def on_server(monkeypatch):
    monkeypatch.setattr(attribution.config, "ENV_IS_REMOTE", True)


def _credit(commit_author: str | None) -> int | None:
    """`user_id_to_credit` for a commit by `commit_author`, against `_ACTIVE_USERS`."""
    session = MagicMock()
    session.execute.side_effect = lambda stmt, params: MagicMock(
        **{"scalars.return_value.first.return_value": _ACTIVE_USERS.get(params["github_username"])}
    )
    with (
        patch.object(attribution, "_fetch_commit_author_login", return_value=commit_author),
        patch.object(attribution, "Session") as session_cls,
    ):
        session_cls.return_value.__enter__.return_value = session
        return user_id_to_credit(MagicMock())


def test_off_our_servers_the_key_owner_keeps_the_credit(monkeypatch):
    # Run locally, pushes go out with your own key or as the local admin user, so there is nothing to correct.
    monkeypatch.setattr(attribution.config, "ENV_IS_REMOTE", False)
    with patch.object(attribution, "_fetch_commit_author_login") as fetch:
        assert user_id_to_credit(MagicMock()) is None
    fetch.assert_not_called()


@pytest.mark.usefixtures("on_server")
def test_on_our_servers_the_commit_author_gets_the_credit():
    assert _credit("paarriagadap") == 62


@pytest.mark.usefixtures("on_server")
def test_authors_without_an_active_admin_account_leave_the_credit_to_the_key_owner():
    # owidbot authors the automatic updates; it has no Grapher user.
    assert _credit("owidbot") is None


@pytest.mark.usefixtures("on_server")
def test_commits_github_cant_tie_to_an_account_leave_the_credit_to_the_key_owner():
    assert _credit(None) is None


def test_github_is_asked_once_and_the_answer_is_left_in_the_environment():
    """`etl run` asks before starting its steps; the step processes inherit the answer through the environment."""
    with patch.object(attribution, "_fetch_commit_author_login", return_value="paarriagadap") as fetch:
        assert commit_author_login() == "paarriagadap"
        assert commit_author_login() == "paarriagadap"
    fetch.assert_called_once()
    assert os.environ[COMMIT_AUTHOR_ENV_VAR] == "paarriagadap"


def _fetch(response: MagicMock) -> str | None:
    """`_fetch_commit_author_login` with GitHub answering `response`."""
    with (
        patch.object(attribution.git, "Repo") as repo,
        patch.object(attribution.requests, "get", return_value=response) as get,
    ):
        repo.return_value.head.commit.hexsha = "abc123"
        login = attribution._fetch_commit_author_login()
    assert get.call_args.args[0] == "https://api.github.com/repos/owid/etl/commits/abc123"
    return login


def test_the_author_is_the_github_account_github_ties_the_commit_to():
    response = MagicMock(**{"json.return_value": {"author": {"login": "paarriagadap"}}})
    assert _fetch(response) == "paarriagadap"


def test_a_commit_email_tied_to_no_github_account_has_no_author():
    response = MagicMock(**{"json.return_value": {"author": None}})
    assert _fetch(response) is None


def test_a_failed_github_lookup_falls_back_without_failing_the_push(capsys):
    # E.g. GitHub's limit for requests without a token.
    response = MagicMock(**{"raise_for_status.side_effect": requests.HTTPError("403 rate limit exceeded")})
    assert _fetch(response) is None
    assert "chart.attribution.github_lookup_failed" in capsys.readouterr().out


def test_a_failed_lookup_isnt_retried_by_every_step():
    with patch.object(attribution, "_fetch_commit_author_login", return_value=None) as fetch:
        assert commit_author_login() is None
        assert commit_author_login() is None
    fetch.assert_called_once()
