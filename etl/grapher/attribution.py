"""Credit the datasets and MDIMs the ETL writes to Grapher to the person behind the push.

On our servers the ETL writes to Grapher as the user "ETL", so the admin would otherwise show "ETL"
as the last editor of every dataset and MDIM. The person behind a push is whoever opened the PR of
the commit the server runs: on production, the PR that merged it; on a staging server, the branch's
PR. That's the person who owns the change, even when a colleague or an agent made the latest commit.
A commit without a PR (owidbot's automatic updates are pushed straight to master) is credited to its
author.

Datasets are written to the database directly, so they take the user's id as it is. MDIMs go through
the admin API with the ETL's key, which belongs to a superuser, and Grapher lets a superuser act as
another user (`x-act-as-user`), as chart-sync already does when it carries a staging edit over to
production.

Charts the ETL pushes are left to "ETL" on purpose: `etl chart-pull` reads any chart revision by
someone else as an edit made in the admin.
"""

import os
from typing import Any

import git
import requests
import structlog
from sqlalchemy import Engine, text
from sqlalchemy.orm import Session

from etl import config
from etl.paths import BASE_DIR

log = structlog.get_logger()

# The GitHub login to credit, or "" when there is none, once looked up (see `github_login_to_credit`).
CREDITED_LOGIN_ENV_VAR = "ETL_CREDITED_GITHUB_LOGIN"


def user_id_to_credit(engine: Engine) -> int | None:
    """The Grapher user to credit a push to, or None to leave it to the ETL's own user.

    Only on our servers, where that user is "ETL". Run elsewhere, the ETL writes as your own user, which
    needs no correction, and with a key that isn't a superuser's it couldn't act as anyone else: Grapher
    would refuse the push.
    """
    if not config.ENV_IS_REMOTE:
        return None
    login = github_login_to_credit()
    if login is None:
        return None
    # Grapher stores GitHub logins the way Tailscale reports them, which is how the staging admin
    # recognises people. Grapher refuses to act as an inactive user.
    stmt = text("SELECT id FROM users WHERE githubUsername = :github_username AND isActive = 1")
    with Session(engine) as session:
        user_id = session.execute(stmt, {"github_username": f"{login}@github"}).scalars().first()
    if user_id is None:
        # Bots (owidbot's automatic updates) and people without an active admin account.
        log.info("grapher.attribution.no_grapher_user", github_login=login)
    return user_id


def github_login_to_credit() -> str | None:
    """GitHub login of the person behind the commit the ETL runs from, or None if there is none.

    Kept in the environment once looked up: `etl run` looks it up before starting its steps, so every
    step process inherits it, however it was started, instead of each one asking GitHub. A deploy can
    push hundreds of datasets and MDIMs, more than GitHub answers in an hour without a token.
    """
    if CREDITED_LOGIN_ENV_VAR not in os.environ:
        os.environ[CREDITED_LOGIN_ENV_VAR] = _fetch_github_login_to_credit() or ""
    return os.environ[CREDITED_LOGIN_ENV_VAR] or None


def _fetch_github_login_to_credit() -> str | None:
    sha = git.Repo(BASE_DIR).head.commit.hexsha
    try:
        # The PR that merged the commit into master, or else the open PRs it belongs to.
        pull_requests = _get_from_github(f"commits/{sha}/pulls")
        if pull_requests:
            return pull_requests[0]["user"]["login"]
        author = _get_from_github(f"commits/{sha}")["author"]
    except requests.RequestException as e:
        # Who to credit isn't worth failing a push over: it falls back to the ETL's own user.
        log.warning("grapher.attribution.github_lookup_failed", commit=sha, error=str(e))
        return None
    # `author` is null when the commit's email isn't linked to a GitHub account.
    return author["login"] if author else None


def _get_from_github(path: str) -> Any:
    headers = {"Accept": "application/vnd.github+json"}
    token = config.GITHUB_TOKEN or config.OWIDBOT_ACCESS_TOKEN
    if token:
        headers["Authorization"] = f"Bearer {token}"
    resp = requests.get(f"https://api.github.com/repos/owid/etl/{path}", headers=headers, timeout=10)
    resp.raise_for_status()
    return resp.json()
