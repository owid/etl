"""Tests for `etl d scan-chart-diff` (apps.utils.scan_chart_diff): which staging-server errors skip
a PR, so that one server that isn't ready doesn't stop the scan of the PRs after it."""

import pandas as pd
import pytest
from click.testing import CliRunner, Result
from sqlalchemy.exc import OperationalError

from apps.utils import scan_chart_diff

UNKNOWN_COLUMN = "(pymysql.err.OperationalError) (1054, \"Unknown column 'c.published' in 'field list'\")"


def _run(monkeypatch, errors: dict[str, Exception]) -> tuple[list[str], Result]:
    """Scan PRs a, b and c, where each PR named in `errors` raises its error. Returns the PRs
    chart-diff ran for, and the CLI result."""
    scanned = []

    class FakeRepo:
        def __init__(self, repo_name):
            pass

        def get_all_prs(self):
            return ["a", "b", "c"]

    def fake_owidbot_cli(args, standalone_mode):
        pr = args[0].removeprefix("etl/")
        if pr in errors:
            raise errors[pr]
        scanned.append(pr)

    monkeypatch.setattr(scan_chart_diff, "GithubApiRepo", FakeRepo)
    monkeypatch.setattr(scan_chart_diff, "owidbot_cli", fake_owidbot_cli)
    result = CliRunner().invoke(scan_chart_diff.cli, ["--dry-run"])
    return scanned, result


@pytest.mark.parametrize(
    "error",
    [
        # pd.read_sql wraps the driver's error, which is how chart-diff's queries raise it
        pd.errors.DatabaseError(f"Execution failed on sql 'select c.published ...': {UNKNOWN_COLUMN}"),
        OperationalError("select 1", {}, Exception(UNKNOWN_COLUMN)),
        OperationalError("select 1", {}, Exception("(2005, \"Unknown MySQL server host 'staging-site-b'\")")),
    ],
)
def test_skippable_error_skips_only_that_pr(monkeypatch, error):
    scanned, result = _run(monkeypatch, {"b": error})
    assert result.exit_code == 0, result.output
    assert scanned == ["a", "c"]


def test_other_errors_still_fail_the_scan(monkeypatch):
    scanned, result = _run(
        monkeypatch, {"b": pd.errors.DatabaseError("Execution failed on sql: (1064, 'syntax error')")}
    )
    assert isinstance(result.exception, pd.errors.DatabaseError)
    assert scanned == ["a"]
