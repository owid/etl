"""Tests for `etl.viz.chart.attribution`: who the charts and MDIMs the ETL pushes are credited to.

GitHub, git and the users table are stubbed, so the tests stay offline.
"""

import os
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
import requests

from etl.viz.chart import attribution
from etl.viz.chart.attribution import CREDITED_LOGIN_ENV_VAR, github_login_to_credit, user_id_to_credit

# Active Grapher users by `githubUsername`, which Grapher stores in Tailscale's `<login>@github` form.
_ACTIVE_USERS = {"paarriagadap@github": 62}


@pytest.fixture(autouse=True)
def login_not_looked_up_yet():
    """Start every test before the lookup, and undo what it leaves in the environment."""
    with patch.dict(os.environ):
        os.environ.pop(CREDITED_LOGIN_ENV_VAR, None)
        yield


@pytest.fixture
def on_server(monkeypatch):
    monkeypatch.setattr(attribution.config, "ENV_IS_REMOTE", True)


def _credit(github_login: str | None) -> int | None:
    """`user_id_to_credit` when GitHub names `github_login`, against `_ACTIVE_USERS`."""
    session = MagicMock()
    session.execute.side_effect = lambda stmt, params: MagicMock(
        **{"scalars.return_value.first.return_value": _ACTIVE_USERS.get(params["github_username"])}
    )
    with (
        patch.object(attribution, "_fetch_github_login_to_credit", return_value=github_login),
        patch.object(attribution, "Session") as session_cls,
    ):
        session_cls.return_value.__enter__.return_value = session
        return user_id_to_credit(MagicMock())


def test_off_our_servers_the_key_owner_keeps_the_credit(monkeypatch):
    # Run locally, pushes go out with your own key or as the local admin user, so there is nothing to correct.
    monkeypatch.setattr(attribution.config, "ENV_IS_REMOTE", False)
    with patch.object(attribution, "_fetch_github_login_to_credit") as fetch:
        assert user_id_to_credit(MagicMock()) is None
    fetch.assert_not_called()


@pytest.mark.usefixtures("on_server")
def test_on_our_servers_the_person_behind_the_commit_gets_the_credit():
    assert _credit("paarriagadap") == 62


@pytest.mark.usefixtures("on_server")
def test_logins_without_an_active_admin_account_leave_the_credit_to_the_key_owner():
    # owidbot authors the automatic updates; it has no Grapher user.
    assert _credit("owidbot") is None


@pytest.mark.usefixtures("on_server")
def test_no_login_leaves_the_credit_to_the_key_owner():
    assert _credit(None) is None


def test_github_is_asked_once_and_the_answer_is_left_in_the_environment():
    """`etl run` asks before starting its steps; the step processes inherit the answer through the environment."""
    with patch.object(attribution, "_fetch_github_login_to_credit", return_value="paarriagadap") as fetch:
        assert github_login_to_credit() == "paarriagadap"
        assert github_login_to_credit() == "paarriagadap"
    fetch.assert_called_once()
    assert os.environ[CREDITED_LOGIN_ENV_VAR] == "paarriagadap"


def test_a_failed_lookup_isnt_retried_by_every_step():
    with patch.object(attribution, "_fetch_github_login_to_credit", return_value=None) as fetch:
        assert github_login_to_credit() is None
        assert github_login_to_credit() is None
    fetch.assert_called_once()


def _fetch(github: dict[str, Any]) -> str | None:
    """`_fetch_github_login_to_credit` for commit abc123, with GitHub answering `github[path]`.

    An exception as the answer fails that request. A path missing from `github` fails the test.
    """

    def get(url: str, headers: dict, timeout: int) -> MagicMock:
        answer = github[url.removeprefix("https://api.github.com/repos/owid/etl/")]
        if isinstance(answer, Exception):
            return MagicMock(**{"raise_for_status.side_effect": answer})
        return MagicMock(**{"json.return_value": answer})

    with (
        patch.object(attribution.git, "Repo") as repo,
        patch.object(attribution.requests, "get", side_effect=get),
    ):
        repo.return_value.head.commit.hexsha = "abc123"
        return attribution._fetch_github_login_to_credit()


def test_whoever_opened_the_pr_gets_the_credit_whoever_made_the_commit():
    # On production the PR that merged the commit, on a staging server the branch's PR. The PR's
    # author owns the change even when a colleague or an agent made the latest commit.
    assert _fetch({"commits/abc123/pulls": [{"user": {"login": "paarriagadap"}}]}) == "paarriagadap"


def test_a_commit_without_a_pr_is_credited_to_its_author():
    # owidbot's automatic updates are pushed straight to master.
    github = {"commits/abc123/pulls": [], "commits/abc123": {"author": {"login": "owidbot"}}}
    assert _fetch(github) == "owidbot"


def test_a_commit_email_tied_to_no_github_account_has_no_author():
    assert _fetch({"commits/abc123/pulls": [], "commits/abc123": {"author": None}}) is None


def test_a_failed_github_lookup_falls_back_without_failing_the_push(capsys):
    # E.g. GitHub's limit for requests without a token.
    assert _fetch({"commits/abc123/pulls": requests.HTTPError("403 rate limit exceeded")}) is None
    assert "chart.attribution.github_lookup_failed" in capsys.readouterr().out
