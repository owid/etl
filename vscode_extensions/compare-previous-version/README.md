# Compare Previous Version Extension

This VSCode extension compares files in date-versioned folders (`YYYY-MM-DD`) with their previous version. It has two parts:

- **Compare Previous Version** (`Cmd+Shift+D`): diff the open file against its previous version.
- **ETL PR Review** (its own icon in the Activity Bar): review a whole branch, such as a dataset update, file by file against the previous versions, with the files whose only changes are dates and hashes set apart, and the reviewed files synced with GitHub's "Viewed" state.

## How the previous version is found

For a file like `etl/steps/data/garden/faostat/2026-11-23/faostat_qcl.py`, the extension looks at the other date folders in `etl/steps/data/garden/faostat/`, and takes the most recent one older than `2026-11-23` that has a file with the same name (e.g. `2026-02-25/faostat_qcl.py`).
Each file finds its own previous version, even when the steps of one update come from different older folders.

The old side comes from the Git commit where the branch and its target diverged (the merge base). The new side is the working file, including edits you haven't committed. You can delete superseded step files in the PR after archiving them. The old files open read-only from Git. A changed filename or namespace stays visible as separate changes.

With GitHub sync enabled and the default base, the extension uses the open PR's target commit. If that commit is missing locally, it asks GitHub for the merge base and checks it against local history. It caches the result for that pair of commits. This never runs `git fetch` or moves Git refs. If GitHub is unavailable, the view identifies the local fallback. Check the base shown in the view or checkout tooltip if you see unexpected files. With incomplete history, fetch the missing history yourself and refresh.

A custom `owidVersionDiff.baseRef` or disabled GitHub sync keeps base resolution local. Outside a Git checkout the standalone shortcut can still compare files on disk.

## Compare Previous Version

1. Open a file that has a date version in its path (e.g., `snapshots/biodiversity/2025-04-07/cherry_blossom.py`).
2. Press `Ctrl+Shift+D` (or `Cmd+Shift+D` on Mac), or use Command Palette > "Compare Previous Version".
3. The extension opens a diff view against the previous version. Press the shortcut again to go back to the file.

## ETL PR Review

A dataset update copies each step folder to a new version folder, so git (and GitHub) show the new files as entirely new.
This view lists the files changed in the current branch (committed or not) since the merge base, and puts each in one group:

| Group | What it means | Clicking it opens |
|-------|---------------|-------------------|
| Meaningful changes | A new-version file that differs from its previous version in more than dates and hashes (see below). | The diff against the previous version. |
| In previous version, missing in new version | A file of an updated step (same name before the first dot) that is in the previous folder but not in the new one, such as a dropped `.countries.json` or `.corrections.yml`. | The old file. |
| New files, with no previous version | A file added in a version folder with no older counterpart. | The file. |
| DAG | The active DAG files (`dag/*.yml`). | The diff against the branch's merge base. |
| Other changed files | Other files without a date folder (scripts, docs), and dated files edited in place. | The diff against the branch's merge base. |
| Only date and hash changes | A snapshot file that differs from its previous version only in the dates and hashes listed below. | The diff against the previous version, to check it. |
| Identical to previous version | Byte-identical copies. | The diff (no changes). |
| DAG archive | `dag/archive/*.yml`, which `etl archive-dag` generates (collapsed). | The diff against the branch's merge base. |

The buttons at the top of the view step to the previous or next file to review (the first five groups), and rescan.

### Worktrees

What the view lists depends on the folder open in the window (the first one, if there are several):

- **The main checkout of a repository with git worktrees:** every checkout, with the main one first. Each one expands to its own groups.
- **A worktree:** only the files of that worktree.
- **A repository without worktrees:** only its files.

In the list of checkouts, next to each name are its branch and, once it has been expanded, how many of the files to review (the first five groups) are reviewed, and its pull request. The tooltip has the details.

- A checkout is scanned when you expand it.
- A checkout whose pull request was merged, with no commit or change after it, shows "PR #N merged · nothing to review" (with a merge icon) and lists no files, since its changes are all in `origin/master` and its worktree can be removed. A detached HEAD counts as merged when its commit is in a merged pull request. This needs `gh`, like the GitHub sync below.
- The previous and next buttons stay within one checkout: the one selected in the view, or else the last one you opened a file from.
- Each checkout keeps its own reviewed checkboxes, synced with its own pull request.

### Keeping up to date

The view rescans a checkout by itself when what it lists may have changed: a commit, a pull, a switched branch, or a file added, removed or edited (also outside VS Code), and it picks up worktrees that were added or removed.
It looks for such changes shortly after VS Code's git sees a change in a repository, when a file is saved, when the view is shown, and when the VS Code window gets focus.
Pull requests are looked up again on those occasions at most every five minutes, to notice the ones merged on GitHub. Refresh does all of this at once.

### Reviewed checkboxes

Each file has a "reviewed" checkbox, and each group has one that ticks or unticks all its files (it shows as ticked when all of them are).

Without a pull request, the checkboxes are kept per workspace and checkout in VS Code, and a file unticks itself when its content (or its previous version's) changes.

When the branch has an open pull request, and the GitHub CLI (`gh`) is installed and logged in, the checkboxes are synced with GitHub's "Viewed" state on that pull request, for your own GitHub user:

- A replacement has one checkbox. When GitHub lists a deletion and an addition separately, it controls both paths and is checked when both are viewed. For a rename, it controls the single path GitHub lists.
- Ticking a file marks it as viewed on GitHub, and unticking it unmarks it. Changes are sent in batches (at most 20 files every 4 seconds), so ticking a large group takes a few seconds; the status bar shows the progress.
- Every refresh reads the "Viewed" state of all the pull request's files, and GitHub's state wins: a file viewed or unviewed in the browser shows up here, and so does GitHub's own reset after a new push changes a file ("Viewed" becomes dismissed, which counts as not reviewed).
- If GitHub rejects a change, the file keeps the state you gave it here, a warning offers to retry, and the change is sent again at the next refresh. The message at the top of the view (in the list of checkouts, the tooltip of each one) counts the changes that have not reached GitHub yet.
- A file that was ticked here but never reached GitHub (ticked before the pull request existed, or while `gh` was not working) is not unticked silently: the next refresh asks whether to mark those files as viewed on GitHub or to untick them here. Unticks made while GitHub was unreachable are not kept: GitHub's state wins for those.
- Files absent from the GitHub diff (such as unpushed files) keep the local state only.
- GitHub only knows the pushed content, so editing a file locally does not untick it while it is viewed on GitHub.

If there is no open pull request, or `gh` is missing or not logged in, the view says so at the top, and once in a notification (in the list of checkouts, in the tooltip of each one), and the checkboxes stay local.
`owidVersionDiff.githubSync` turns the sync off (and with it the detection of merged pull requests), and `owidVersionDiff.ghPath` sets where `gh` is (by default it is looked up on the PATH, then in `/opt/homebrew/bin` and `/usr/local/bin`).

### What counts as a date and hash change

These are the changes that every snapshot update makes, in `.dvc` files only. A file goes to "Only date and hash changes" when each of its changed lines becomes equal to its counterpart after rewriting the parts below; any other change puts it in "Meaningful changes".
The diffs always show every change, including these.

| Rule (`owidVersionDiff.noiseRules`) | What is rewritten |
|-------------------------------------|-------------------|
| `dvc-outs` | The `md5`, `size` and `nfiles` values under `outs:` (not `path`). |
| `dvc-date-accessed` | The value of `date_accessed`. |
| `dvc-date-published` | The value of `date_published`. |
| `dvc-citation-dates` | Years, and the date right after "accessed", in `attribution` and `citation_full` (one-line or block values). |

To treat one of these as a meaningful change (for example, so that a changed `date_published` puts the file among the meaningful changes), remove its rule from `owidVersionDiff.noiseRules`.
`owidVersionDiff.baseRef` (default `origin/master`) sets what the branch is compared with.

### Command line

The same classification runs in a terminal, which is handy outside VS Code or for an agent reviewing a PR (`dist/` is built by `make vsce-compile EXT=compare-previous-version`, and also ships inside the installed extension, in `~/.vscode/extensions/owid.compare-previous-version-<version>/dist/cli.js`):

```bash
node vscode_extensions/compare-previous-version/dist/cli.js [repo dir] [--base origin/master] [--offline] [--hunks] [--noise] [--all] [--json]
```

`--offline` skips GitHub and uses local `origin/master`. An explicit `--base <ref>` also skips GitHub. `--hunks` prints the meaningful hunks, `--noise` the line pairs whose only change is a date or hash, `--all` also lists identical files, and `--json` everything as JSON.

## Installation

From the repository root, `make vsce-compile EXT=compare-previous-version INSTALL=1` (or `make vsce-sync`), then reload the window.
