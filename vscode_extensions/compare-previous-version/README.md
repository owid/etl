# Compare Previous Version Extension

This VS Code extension compares files across date-versioned folders (`YYYY-MM-DD`) and helps you review a branch.

- **Compare Previous Version** (`Cmd+Shift+D`) opens a diff of the active file against its previous version.
- **ETL PR Review** in the Activity Bar groups changes by pipeline channel or repository area and syncs reviewed files with GitHub's "Viewed" state.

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

The view includes committed changes, local edits and untracked files. Only sections with changes appear. For example, a new Garden script, a modified Garden metadata file and an unchanged copy all stay under **Garden**.

| Section | Contents |
|---------|----------|
| Snapshot | Scripts and data references in `snapshots/` |
| Meadow, Garden, Grapher, External, Open Numbers | One section for each channel in `etl/steps/data/` |
| Viz, Export | Steps in `etl/steps/viz/` and `etl/steps/export/` |
| DAG | Active DAG files and a collapsed **Archived** subgroup for `dag/archive/` |
| Analyses | Notebooks, scripts and supporting files in `docs/analyses/` |
| ETL core | Framework code, libraries, tests, schemas and API search |
| Tools | Apps, scripts, skills, extensions, project configuration and remaining files |
| Docs | The rest of `docs/`, top-level Markdown and reStructuredText files, and the license |

Sections group files by the kind of change. Empty groups stay hidden. When a section has just one group, both names share one heading, such as **Garden · Updated**. Hover over a filename for the full path and comparison details.

| Group | Contents | Default |
|-------|----------|---------|
| Updated | Edits in place and new dated versions with substantive changes | Expanded |
| New | Files without a previous counterpart | Expanded |
| Deleted | Removed files and companions omitted from the new version, such as a dropped `.countries.json` | Expanded |
| Trivial changes | Files whose differences are limited to the enabled rules below | Collapsed |
| Unchanged | Byte-identical copies from a previous version | Collapsed |
| Archived | Generated DAG history under `dag/archive/` | Collapsed |

**Previous** and **Next** visit Updated, New and Deleted in that order within each section. The remaining groups are available for inspection. A section with only collapsed groups starts collapsed too.

A replacement appears once, even if the old file was deleted during archiving. It opens a diff against the previous version. A missing companion opens the old file. Edits in place compare against the merge base.

### Reviewing notebooks

Opening a changed notebook from the panel shows a read-only comparison of code, Markdown and saved outputs in VS Code's notebook editor. Mixed changes have execution details filtered out. The extension never executes cells or rewrites the notebook. Reopen the comparison after editing to see the latest saved version.

For changes limited to run details, metadata or formatting, the panel opens a JSON diff so you can inspect those fields. A notebook that fails to parse stays in the review queue with a warning and a raw diff. New notebooks outside `docs/analyses/` also get a warning. Existing notebooks stay in their own section.

### Worktrees

What the view lists depends on the folder open in the window (the first one, if there are several):

- **The main checkout of a repository with git worktrees:** every checkout, with the main one first. Each one expands to its own groups.
- **A worktree:** only the files of that worktree.
- **A repository without worktrees:** only its files.

In the list of checkouts, next to each name are its branch and, once it has been expanded, how many files in the review queue are reviewed, and its pull request. The tooltip has the details.

- A checkout is scanned when you expand it.
- A checkout whose pull request was merged, with no commit or change after it, shows "PR #N merged · nothing to review" (with a merge icon) and lists no files, since its changes are all in `origin/master` and its worktree can be removed. A detached HEAD counts as merged when its commit is in a merged pull request. This needs `gh`, like the GitHub sync below.
- The previous and next buttons stay within one checkout: the one selected in the view, or else the last one you opened a file from.
- Each checkout keeps its own reviewed checkboxes, synced with its own pull request.

### Keeping up to date

The view rescans a checkout by itself when what it lists may have changed: a commit, a pull, a switched branch, or a file added, removed or edited (also outside VS Code), and it picks up worktrees that were added or removed.
It looks for such changes shortly after VS Code's git sees a change in a repository, when a file is saved, when the view is shown, and when the VS Code window gets focus.
Pull requests are looked up again on those occasions at most every five minutes, to notice the ones merged on GitHub. Refresh does all of this at once.

### Reviewed checkboxes

A section checkbox marks all its files, including those in collapsed subgroups. A subgroup checkbox affects only that subgroup. The section checkbox is ticked when all files are reviewed. The summary above the sections counts progress through the review queue only.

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

### What counts as a trivial change

The same rules apply to dated copies and edits in place. A file goes under **Trivial changes** only when the enabled rules account for all differences. Snapshot diffs still show all lines. Notebook comparisons preserve edits to code, Markdown, figures, output data and unrelated metadata.

| Rule (`owidVersionDiff.noiseRules`) | What is rewritten |
|-------------------------------------|-------------------|
| `dvc-outs` | The `md5`, `size` and `nfiles` values under `outs:` (not `path`). |
| `dvc-date-accessed` | The value of `date_accessed`. |
| `dvc-date-published` | The value of `date_published`. |
| `dvc-citation-dates` | Years, and the date right after "accessed", in `attribution` and `citation_full` (one-line or block values). |
| `notebook-execution-count` | `execution_count` on code cells and their `execute_result` outputs. |
| `notebook-execution-time` | Known Jupyter timestamps in code cell metadata under `execution` and `ExecuteTime`. |

To include a particular kind of change in the review queue, remove its rule from `owidVersionDiff.noiseRules`.
`owidVersionDiff.baseRef` (default `origin/master`) sets what the branch is compared with.

### Command line

The same classification runs in a terminal, which is handy outside VS Code or for an agent reviewing a PR (`dist/` is built by `make vsce-compile EXT=compare-previous-version`, and also ships inside the installed extension, in `~/.vscode/extensions/owid.compare-previous-version-<version>/dist/cli.js`):

```bash
node vscode_extensions/compare-previous-version/dist/cli.js [repo dir] [--base origin/master] [--offline] [--hunks] [--noise] [--all] [--json]
```

`--offline` skips GitHub and uses local `origin/master`. An explicit `--base <ref>` also skips GitHub. `--hunks` prints the meaningful hunks, `--noise` the line pairs whose only change is a date or hash, `--all` also lists identical files, and `--json` includes the section, subgroup, change type and notebook summary for each applicable file. Notebook summaries report changes to cells and outputs. The CLI omits notebook JSON hunks.

## Installation

From the repository root, `make vsce-compile EXT=compare-previous-version INSTALL=1` (or `make vsce-sync`), then reload the window.
