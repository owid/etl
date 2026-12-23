#
#  git.py
#  etl
#

"""
Helpers for working with Git in an ETL flow.
"""

import time
from dataclasses import dataclass
from functools import wraps
from pathlib import Path
from typing import Any, cast

import requests
import sh
from git import GitCommandError, Repo
from structlog import get_logger

from etl.config import TLS_VERIFY
from etl.paths import BASE_DIR

CACHE_DIR = Path("~/.owid/git")
# Initialize logger.
log = get_logger()


class RepoAlreadyExists(Exception):
    pass


@dataclass
class GithubRepo:
    org: str
    repo: str

    @property
    def github_url(self) -> str:
        return f"https://github.com/{self.org}/{self.repo}"

    @property
    def cache_dir(self) -> Path:
        return Path(f"~/.owid/git/{self.org}/{self.repo}").expanduser()

    def ensure_cloned(self, shallow: bool = True) -> None:
        """
        Ensuret that a copy of this repo has been cloned and is up to date.
        """
        dest_dir = self.cache_dir
        if not dest_dir.is_dir():
            dest_dir.parent.mkdir(parents=True, exist_ok=True)
            if shallow:
                sh.git("clone", "--depth=1", self.github_url, dest_dir.as_posix(), _fg=True)  # ty: ignore[not-callable]
            else:
                sh.git("clone", self.github_url, dest_dir.as_posix(), _fg=True)  # ty: ignore[not-callable]
        else:
            self.update_and_reset()

    def update_and_reset(self) -> None:
        """
        Fetch new changes from origin and do a hard reset of the repo from
        origin/<current-branch>. The hard reset is to avoid the update breaking if
        there have been force pushes from master.
        """
        if not self.cache_dir.is_dir():
            raise Exception("cannot update repo until repo is cloned")

        self._git("fetch")
        self._git("reset", "--hard", f"origin/{self.branch_name}")

    @property
    def branch_name(self) -> str:
        "Return the current branch name of the checked out repo."
        # in newer versions of git we can do "git branch --show-current"
        # but these aren't available on Ubuntu 18.04 on live
        return self._git("symbolic-ref", "--short", "HEAD")

    @property
    def latest_sha(self) -> str:
        """SHA of master in the local clone, or on GitHub when the repo isn't cloned yet.

        A step that depends on this repo needs the SHA for its checksum even when the repo itself
        won't be cloned, e.g. `etlr <step> --only` on a fresh machine.
        """
        master_file = self.cache_dir / ".git/refs/heads/master"
        if not master_file.is_file():
            return self.latest_remote_sha()

        return master_file.read_text().strip()

    def _git(self, *args: str, **kwargs: Any) -> str:
        "Execute a git command in the context of this repo."
        # NOTE: since sh 2.0, commands return the decoded stdout as a str (pass
        # _return_cmd=True to get the old RunningCommand object back).
        return cast(
            str,
            sh.git("--no-pager", *args, _cwd=self.cache_dir.as_posix(), **kwargs).strip(),  # ty: ignore[not-callable]
        )

    def is_up_to_date(self) -> bool:
        "Returns true if remote has no new changes, false otherwise."
        if not self.cache_dir.is_dir():
            return False

        return self.latest_remote_sha() == self.latest_sha

    def latest_remote_sha(self) -> str:
        "Return the latest commit SHA of the remote branch."
        # we rely on the smart HTTPS protocol for Git served by Github
        # https://www.git-scm.com/docs/http-protocol
        #
        # Responses look like this:
        #
        # S: 200 OK
        # S: Content-Type: application/x-git-upload-pack-advertisement
        # S: Cache-Control: no-cache
        # S:
        # S: 001e# service=git-upload-pack\n
        # S: 0000
        # S: 004895dcfa3633004da0049d3d0fa03f80589cbcaf31 refs/heads/maint\0multi_ack\n
        # S: 003fd049f6c27a2244e12041955e262a404c7faba355 refs/heads/master\n
        # S: 003c2cb58b79488a98d2721cea644875a8dd0026b115 refs/tags/v1.0\n
        # S: 003fa3c2e2402b99163d1d59756e5f207ae21cccba4c refs/tags/v1.0^{}\n
        # S: 0000

        uri = self.github_url + "/info/refs?service=git-upload-pack"
        resp = requests.get(uri, verify=TLS_VERIFY)
        resp.raise_for_status()
        lines = resp.content.decode("latin-1").splitlines()

        for line in lines:
            # XXX some repos now use "main" instead of "master"
            if line.count(" ") == 1 and line.endswith("refs/heads/master"):
                # the first four bytes are the line length, ignore them
                sha = line.split(" ")[0][4:]
                return cast(str, sha)

        raise Exception("Could not find latest remote SHA in response")


class GitError(Exception):
    pass


def log_time(func):
    @wraps(func)
    def wrapper(*args, **kwargs):
        log.info(f"{func.__name__}.start")
        start_time = time.time()
        result = func(*args, **kwargs)
        end_time = time.time()
        log.info(f"{func.__name__}.end", t=end_time - start_time)
        return result

    return wrapper


# @log_time
def get_file_at_merge_base(file_path: str, base_branch: str = "master", repo_path: Path | str = BASE_DIR) -> str | None:
    """Content of ``file_path`` at the merge base of ``origin/<base_branch>`` and HEAD.

    Returns None when the file does not exist at the merge base, or when the merge base cannot
    be resolved at all (e.g. no ``origin`` remote) — callers treat both as "no previous version".
    """
    repo = Repo(repo_path)
    try:
        merge_base = repo.git.merge_base(f"origin/{base_branch}", "HEAD").strip()
        return repo.git.show(f"{merge_base}:{file_path}")
    except GitCommandError:
        return None


def get_changed_files(
    current_branch: str | None = None,
    base_branch: str | None = None,
    repo_path: Path | str = BASE_DIR,
    only_committed: bool = False,
    fetch: bool = False,
    include_diff: bool = True,
) -> dict[str, dict[str, str]]:
    """Return files that are different between the current branch and the specified base branch. This can
    be really slow if the number of files is large.

    :param fetch: If True, fetch the latest changes from the remote repository. This can be slow.
    :param include_diff: If True, also fetch the per-file diff content (the "diff" value). This requires one
        extra git call per changed file, so set to False when only file paths/statuses are needed.
    """
    repo = Repo(repo_path)

    if current_branch is None:
        # If not specified, use the current branch.
        current_branch = repo.active_branch.name
    else:
        # Otherwise, switch to the given branch to compare from.
        repo.git.checkout(current_branch)

    if base_branch is None:
        # If not specified, use "master" branch.
        base_branch = "master"

    # If comparing branch to itself, return empty dict
    if current_branch == base_branch:
        return {}

    # Fetch the latest changes from the remote repository
    if fetch:
        repo.remotes.origin.fetch()

    # Find the common ancestor of the remote base branch and the current local branch.
    # In other words, "merge_base" is the last common commit between those two branches.
    merge_base = repo.git.merge_base(f"origin/{base_branch}", f"{current_branch}").strip()

    # Create a dictionary {file_path: {"status": status, "diff": diff_content}}, where
    # * status is the change status, namely: 'M' if the file was modified, 'A' if appended, 'D' if deleted.
    # * diff_content shows the difference between files.
    changes = {}

    # Get the diff between the current branch and the base branch.
    diff_index = repo.git.diff(f"{merge_base}..{current_branch}", name_status=True, no_renames=True)
    if diff_index:
        for line in diff_index.splitlines():
            parts = line.split("\t")
            if len(parts) == 2:
                status, file_path = parts
                # Fetch diff content (skip when not needed, it's one git call per file).
                diff_content = (
                    repo.git.diff(f"{merge_base}...{current_branch}", "--", file_path, p=True) if include_diff else ""
                )
                changes[file_path] = {"status": status, "diff": diff_content}
            else:
                # Not sure if this could happen.
                log.error(f"Could not parse diff line: {line}")

    if not only_committed:
        # Include uncommitted changes
        uncommitted_diff = repo.git.diff(name_status=True, no_renames=True)
        if uncommitted_diff:
            for line in uncommitted_diff.splitlines():
                parts = line.split("\t")
                if len(parts) == 2:
                    status, file_path = parts
                    diff_content = repo.git.diff("--", file_path, p=True) if include_diff else ""
                    changes[file_path] = {"status": status, "diff": diff_content}

        # Add untracked files.
        changes.update({file_path: {"status": "A", "diff": ""} for file_path in repo.untracked_files})

    return changes
