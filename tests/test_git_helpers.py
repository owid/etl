from pathlib import Path

import pytest

from etl import git_helpers
from etl.git_helpers import GithubRepo


@pytest.fixture
def repo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> GithubRepo:
    monkeypatch.setenv("HOME", str(tmp_path))
    return GithubRepo("open-numbers", "ddf--gapminder--systema_globalis")


def test_latest_sha_reads_the_local_clone(repo: GithubRepo, monkeypatch: pytest.MonkeyPatch) -> None:
    master = repo.cache_dir / ".git/refs/heads/master"
    master.parent.mkdir(parents=True)
    master.write_text("a" * 40 + "\n")
    monkeypatch.setattr(GithubRepo, "latest_remote_sha", lambda self: pytest.fail("asked GitHub"))

    assert repo.latest_sha == "a" * 40


def test_latest_sha_asks_github_when_not_cloned(repo: GithubRepo, monkeypatch: pytest.MonkeyPatch) -> None:
    # A step depending on the repo needs its checksum even when `--only` won't clone it.
    monkeypatch.setattr(GithubRepo, "latest_remote_sha", lambda self: "b" * 40)

    assert repo.latest_sha == "b" * 40
    assert not repo.cache_dir.exists()


def test_latest_remote_sha_parses_the_master_ref(repo: GithubRepo, monkeypatch: pytest.MonkeyPatch) -> None:
    body = (
        "001e# service=git-upload-pack\n0000"
        f"0155{'c' * 40} HEAD\0multi_ack symref=HEAD:refs/heads/master\n"
        f"003f{'d' * 40} refs/heads/master\n"
        "0000"
    )

    class Response:
        content = body.encode("latin-1")

        def raise_for_status(self) -> None:
            pass

    monkeypatch.setattr(git_helpers.requests, "get", lambda *a, **k: Response())

    assert repo.latest_remote_sha() == "d" * 40
