import click
import pandas as pd
import streamlit as st
from rich_click.rich_command import RichCommand
from sqlalchemy.exc import OperationalError, ProgrammingError
from structlog import get_logger

from apps.owidbot.cli import cli as owidbot_cli
from etl import config
from etl.git_api_helpers import GithubApiRepo

config.enable_sentry()

log = get_logger()

# Errors from a PR's staging server that skip that PR: (text in the error, log event suffix).
SKIPPABLE_ERRORS = [
    # PRs without a staging server
    ("Unknown MySQL server host", "unknown-host"),
    # Server is likely not ready yet
    ("Can't connect to MySQL server", "cant-connect"),
    # Server reset the connection mid-query (being refreshed/restarted)
    ("Lost connection to MySQL server", "lost-connection"),
    # MySQL is being refreshed: the database or its tables aren't there yet
    ("Unknown database", "unknown-database"),
    ("doesn't exist", "missing-table"),
    # The server's schema is behind this code's: an owid-grapher migration it hasn't run yet,
    # e.g. a PR whose owid-grapher branch hasn't merged master
    ("Unknown column", "unknown-column"),
]


@click.command(name="scan-chart-diff", cls=RichCommand, help=__doc__)
@click.option(
    "--dry-run/--no-dry-run",
    default=False,
    type=bool,
    help="Print to console, do not post to Github.",
)
def cli(dry_run: bool) -> None:
    """Scan all open PRs in the etl repository and run
    `etl owidbot etl/branch --services chart-diff` against them.
    """
    repo = GithubApiRepo(repo_name="etl")
    active_prs = repo.get_all_prs()

    log.info("scan-chart-diff.init", active_prs=active_prs)

    for pr in active_prs:
        log.info("scan-chart-diff.start", pr=pr)
        args = [f"etl/{pr}", "--services", "chart-diff"]
        if dry_run:
            args.append("--dry-run")

        try:
            # Make sure to clear state, otherwise we'd be using cached state from previous
            # branch.
            st.session_state.clear()
            owidbot_cli(args, standalone_mode=False)
        except (OperationalError, ProgrammingError, pd.errors.DatabaseError) as e:
            # A server that isn't there or isn't ready shouldn't stop the scan of the PRs after
            # it. pd.read_sql wraps the driver's error in pd.errors.DatabaseError, keeping its
            # text, so match on the text whatever the class.
            reason = next((reason for marker, reason in SKIPPABLE_ERRORS if marker in str(e)), None)
            if reason is None:
                raise
            log.warning(f"scan-chart-diff.{reason}", pr=pr)
