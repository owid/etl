"""Credit the charts and MDIMs the ETL pushes to the person behind the push.

On our servers the ETL pushes with the admin API key of the Grapher user "ETL", so the admin would
otherwise show "ETL" as the last editor of every chart and MDIM the ETL changes. The person behind
a push is the author of the commit the server runs: on production, the merged PR (a squash merge
keeps the PR's author as the commit's author); on a staging server, the latest commit on the branch.
The ETL's key belongs to a superuser, which Grapher lets act as another user (`x-act-as-user`), as
chart-sync already does when it carries a staging edit over to production.
"""

import os

import git
import requests
import structlog
from sqlalchemy import text
from sqlalchemy.orm import Session

from etl import config
from etl.config import OWIDEnv
from etl.paths import BASE_DIR

log = structlog.get_logger()

# The commit author's GitHub login, or "" when there is none, once looked up (see `commit_author_login`).
COMMIT_AUTHOR_ENV_VAR = "ETL_COMMIT_AUTHOR_GITHUB_LOGIN"


def user_id_to_credit(owid_env: OWIDEnv) -> int | None:
    """The Grapher user to push charts and MDIMs as, or None to leave them to the API key's owner.

    Only on our servers, where the key is the ETL's. Run elsewhere, the ETL pushes with your own key or
    as the local admin user, which needs no correction, and a key that isn't a superuser's can't act
    as anyone else: Grapher would refuse the push.
    """
    if not config.ENV_IS_REMOTE:
        return None
    login = commit_author_login()
    if login is None:
        return None
    # Grapher stores GitHub logins the way Tailscale reports them, which is how the staging admin
    # recognises people. Grapher refuses to act as an inactive user.
    stmt = text("SELECT id FROM users WHERE githubUsername = :github_username AND isActive = 1")
    with Session(owid_env.engine) as session:
        user_id = session.execute(stmt, {"github_username": f"{login}@github"}).scalars().first()
    if user_id is None:
        # Bots (owidbot's automatic updates) and people without an active admin account.
        log.info("chart.attribution.no_grapher_user", github_login=login)
    return user_id


def commit_author_login() -> str | None:
    """GitHub login of the author of the commit the ETL runs from, or None if there is none.

    Kept in the environment once looked up: `etl run` looks it up before starting its steps, so every
    step process inherits it, however it was started, instead of each one asking GitHub. A deploy can
    push hundreds of charts, more than GitHub answers in an hour without a token.
    """
    if COMMIT_AUTHOR_ENV_VAR not in os.environ:
        os.environ[COMMIT_AUTHOR_ENV_VAR] = _fetch_commit_author_login() or ""
    return os.environ[COMMIT_AUTHOR_ENV_VAR] or None


def _fetch_commit_author_login() -> str | None:
    sha = git.Repo(BASE_DIR).head.commit.hexsha
    headers = {"Accept": "application/vnd.github+json"}
    token = config.GITHUB_TOKEN or config.OWIDBOT_ACCESS_TOKEN
    if token:
        headers["Authorization"] = f"Bearer {token}"
    try:
        resp = requests.get(f"https://api.github.com/repos/owid/etl/commits/{sha}", headers=headers, timeout=10)
        resp.raise_for_status()
    except requests.RequestException as e:
        # Who to credit isn't worth failing a push over: it falls back to the key's owner.
        log.warning("chart.attribution.github_lookup_failed", commit=sha, error=str(e))
        return None
    # `author` is null when the commit's email isn't linked to a GitHub account.
    author = resp.json().get("author")
    return author["login"] if author else None
