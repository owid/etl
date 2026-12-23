# Commits, the PR description and step 10: Codex review

Done when: checklist items `[commit]`, `[commit-final]`, `[pr-review]`, `[10]` are closed with evidence (`scripts/progress.py check <short_name>`).

## Committing and pushing

**Keep edits uncommitted until the user says yes, then commit and push together.** Uncommitted edits show in their editor's Source Control view; a commit that waits for its push shows neither there nor on the PR. Two moments usually need a yes:

- **`[commit]`, when the data steps and their metadata checks are done.** The staging server is built from what is pushed, so the indicator upgrade, the audits and the Anomalist pass need it. Ask for it on its own, so the checks run while the user does something else.
- **`[commit-final]`, after the user's review of the hand-off.** Everything edited since goes in one push, and if the user approved removal, this yes covers archiving the old version and then deleting its superseded files before PR review. Once the staging build of that push is green, verify the upgrade as described below, run each audit that `progress.py check <short_name> --before merge` lists as reopened, read owidbot's data-diff again, and approve the charts the user agreed to.

**Check the final staging build before approving charts.** Run `.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py staging <short_name> verify` (step 7). Read the report for remaining references to older indicators, including drafts. Repeat after a staging reset or a review edit that changes indicator IDs.

If remapping is needed after archiving, use step 7's database mapping. `etl indicator-upgrade auto` can miss a predecessor once it leaves the active DAG. Check `upsert` and `map`, resolve unmatched indicators and review the `map --apply` preview. Then run `upgrade --apply` and `verify` again. Show the user any charts whose content changed before approving them.

A yes covers the edits it was given for: edits made after it stay uncommitted until the user says yes again, even when a stage would commit them.

`pr <short_name> commit` without `--apply` lists what is ready and commits nothing: show the user that. The one commit to this PR made without asking is `pr open`'s, of the files `etl update` copied, so that every later edit shows as a change. When an answer during the review changes what a chart shows, refresh staging from the working tree (`STAGING=<branch> .venv/bin/etlr grapher://grapher/<namespace>/<new_version>/<short_name> --grapher`), so the user reviews the result; when that upload is refused (`AccessDenied`), ask for a yes to push.

Split the changes into commits by what they do, and use descriptive commit messages with appropriate emojis (the one auto-prepended by `etl pr` for the chosen category + 🤖 for AI-written code).

**`.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py pr <short_name> commit -m "<message>" <paths>... --apply`** does the check below, stages only the given paths, commits, flags what the pre-commit hook left unstaged, pushes and confirms the remote moved. It also says how the staging server's build of the previous push went.

**A failed staging build is read when it is reported, not at step 7.** Until a build of the branch is green, its staging server doesn't hold the branch's data, and the upsert, the indicator upgrade and every audit of step 7 run on something else. Open the build the stage links and fix what it shows. An `Unknown column` error means the staging database follows a schema change on master that the branch lacks: merge master into the branch and push. The one failure to expect is the build of `pr open`'s own push (see step 2). `pr <short_name> body` writes the PR body's mechanical sections to `workbench/<short_name>/pr_body.md`.

**Verify the branch immediately before every commit** (`git branch --show-current`). The session shares its checkout with the user's IDE — a branch switch there silently moves your shell too, and a commit then lands on whatever branch the IDE left behind. The failure is quiet: `git push -u origin <branch>` pushes the (empty) local PR branch, reports "Everything up-to-date", and the PR stays empty. Recover by cherry-picking the stray commit onto the right branch (don't force-move the other branch's pointer).

Keep the PR-body draft under `workbench/<short_name>/` (or re-fetch it with `gh pr view <num> --json body --jq .body` before each edit) — not in the session scratchpad. The body gets re-edited throughout the update, and scratchpad files don't survive session resumes.

**The PR title is `Update <dataset>`,** with the dataset's name as the admin shows it (the garden `dataset.title`, else the origin title), e.g. `📊🤖 Update OECD Official Development Assistance (ODA)`: no catalog path, date or version, since the body says which release it is. A grouped update names each dataset, with shorter names when the title gets long. `pr open` sets it; fix one it got wrong with `gh pr edit --title`.

At the end of the workflow, update the PR description with:
- A **tracking-issue link** as the first line of the Summary — e.g. `Tracks: [owid/owid-issues#NNNN](https://github.com/owid/owid-issues/issues/NNNN)`. Most data updates have a corresponding `owid-issues` ticket; try to find it by searching the title or `<short_name>` first, and **ask the user for the issue number if you can't locate one** rather than skipping the link silently. Record it as `source.tracking_issue` in `update-context.yml` (null when the update has none): the after-merge `progress.py check` reads it to confirm the issue was closed.
- A summary of key changes at the top, including the `Pipeline structure: …` line from step 0b
- Collapsed `<details>` sections **only for the pipeline steps that changed in a non-obvious way**. Skip any step that's just the boilerplate generated by `etl update` — don't add a placeholder like "unchanged from boilerplate". The Summary already explains the why; per-step sections are only for the how, when the how isn't obvious from the diff.

## PR review by the author

After the final push, ask the user to compare the PR’s code and metadata with the previous version. Offer **ETL PR Review** in VS Code or the **Changes after the initial update** link in the PR description. The link shows edits since the initial copy. Review by a colleague is optional.

Record the user’s sign-off in `[pr-review]` before marking the PR ready. If they already reviewed the changes, only show them what changed since. For any fixes, get approval to push, repeat the affected checks and show the user the result.

## 10) Codex review: trigger, address comments and resolve threads

- **One round, at the end, through [`/babysit-pr`](../../babysit-pr/SKILL.md) in a background agent.** Start it when every step before `[10]` is done: the user has signed off, the last data or metadata change is pushed and the reopened audits are closed. **Mark the PR ready first** (`gh pr ready`): that starts a Codex review of the head by itself, and it is the round to follow. Give the babysitter the time the PR was marked ready, and tell it that no trigger was posted, so it waits for that round before requesting one. A second round on the same content finds nothing new. A round started while edits still come is superseded before it is read. The review must cover the content that gets merged and announced, so run it again only after a later push that changes the PR's own content (step code, metadata, snapshots, DAG entries). Merging master into the branch or deleting the old version's already archived files doesn't change that content. Before pushing again, wait for the current round to complete and handle its findings: a later request doesn't clear them, they stay as open threads.
- **Work on the drafts while it runs** (steps 8, 9 and the producer message). Change them only if a finding changes the data. A finding whose fix changes the data or a reader-facing text goes back to the user, since they signed off on something else.
- **`/babysit-pr` does the rest:** posting the request, telling Codex's answer apart on each channel it uses, judging and fixing findings, replying and resolving threads, and the checks meanwhile. For a single look, its `pr_status.py` prints the verdict and the commit it covers.
- Tell the babysitter what is deliberate in an update, so it rebuts instead of reverting: the archive entries written by `etl archive-dag` and the subsequent deletion of superseded files ("Removing the old version & reordering the DAG").
