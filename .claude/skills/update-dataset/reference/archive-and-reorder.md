# Removing the old version and reordering the DAG

Done when: checklist item `[archive]` is closed with evidence (`scripts/progress.py check <short_name>`).

## Removing the old version & reordering the DAG

After the ETL update, `etl update` appends the new version entries to the **bottom** of the main DAG file while the old version's entries stay in their original slot. **Always ask the user** whether to remove the old version, in the hand-off message, which gathers the decisions (SKILL.md, "Messages to the user") — but never skip this checklist item, and when the user agrees, always do the reorder too.

**Before removing a DAG entry**, finish the indicator upgrade on staging (step 7) and verify that no published or draft chart still needs the old version. Resolve remaining references, including MDims and narrative charts, or keep the affected steps active. PR review can happen on either side of archiving.

**Timing for approved removals.** Reviewers compare consecutive versions with the `compare-previous-version` VS Code extension. It diffs the open step file against the same-named file in the nearest lower `YYYY-MM-DD` sibling folder at the Git merge base. The previous version can therefore be deleted before PR review.

- **DAG entries.** Remove and archive right after the user's QA sign-off, with the final push (sequence in step 1 below). The user's approval covers these commits. Until then the old entries also let the data-diff find the version it compares with. Finish comparisons requiring `--rebuild-old` while the steps are active. `etl archive-dag` reconstructs from the committed DAG history.
- **Old step files (`.py`, `.meta.yml`, `.dvc`).** Keep them until the user signs off on QA and the generated archive is committed, then delete them in a separate commit before PR review, in the same push as the archive. A Codex round that sees the files gone may flag the deletion as premature, so brief the babysitter that the deletion is deliberate. Don't modify them in the meantime. Finish snapshot and harmonization comparisons while the old files are still on disk. If review reopens one of these checks, run it in a separate checkout with the old inputs from the merge base.

**Before deleting files, grep the tests for the old version's paths** (`rg "<ns>/<old_version>" tests/ apps/`). A test that reads a *real* step file — to pick up its `dataset.owners`, say — fails as soon as the file is gone, and the unit-test build is the only thing that notices. Point such tests at the latest version found by globbing rather than at a new hardcoded one, so the next update doesn't break them again, and run `make unittest` before pushing the deletion. Paths that only appear as string fixtures need nothing.

Complete the Final QA hand-off (Anomalist / Chart Diff / data-diff) before removal. Anomalist's upgrade detectors need the old *grapher dataset* in the local catalog, so keep that dataset available.

Workflow when the user agrees:

**Steps 1 to 4 are one command for the main DAG file:** `.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py archive <short_name>` shows the edit, and `--apply` makes it. It takes the old entries out, puts the new block in their slot in the nested form with the old section comment, order and comments, declares again the inputs only the old block declared, and writes nothing unless the DAG is otherwise the same. It lists the old block's comments it couldn't place: copy those that still hold. When it refuses (an active step still reads the old version, or a block it can't read), it says why; the steps below are then done by hand.

1. **Delete the old version's dag entries.** Remove its entries (snapshot → meadow → garden → grapher) from the main DAG file (e.g., `dag/poverty_inequality.yml`). The archive dag (`dag/archive/*.yml`) is **not** edited by hand — `etl archive-dag` reconstructs it from git history, recording each removed step with the commit where it was last active (for recovery via `git checkout`).
   - **Commit the removal BEFORE running `etl archive-dag`.** The tool reconstructs from *committed* git history — an uncommitted working-tree removal is invisible to it, and it will instead pick up whatever earlier removals are already committed. Sequence: edit dag → commit → `etl archive-dag` → scope → commit the archive.
   - **Branch runs are squash-safe.** When run on a feature branch, the recovery marker points at the merge-base with `origin/master` (a master commit that survives the squash-merge), branch-only transient steps (created and reverted within the PR) are skipped automatically (`archive_dag.skip_branch_only_step` in the log), and re-runs don't churn markers that are already valid — only markers whose SHA is unreachable from master get replaced. No post-merge fixup pass is needed; committing more to the PR after archiving is fine.
   - **A conflict in `dag/archive/*.yml` when merging master means both sides appended entries. Regenerate it, don't merge the blocks by hand.** Resolve the file to master's version, finish the merge commit, then rerun `etl archive-dag`: your removal is now in committed history, so it re-appends your dataset's block with a fresh marker. Scope the result as in the next bullet and commit.
   - **`etl archive-dag` reconciles the *entire* archive, not just your dataset.** If the archive was stale, one run can append **hundreds of unrelated lines** across many archive files, plus marker comments — noise that doesn't belong in a data-update PR and that Codex will question. Keep the commit scoped: after running it, `git checkout -- dag/archive/` to drop the unrelated files, then re-add **only** your dataset's block to `dag/archive/main.yml` (copy the exact entry `archive-dag` generated, including its `# archived; last active in <sha> on <date>` marker). The block you keep is genuine tool output, so it stays consistent with future full regenerations.
2. **Move the new entries into the old slot** so the dataset stays grouped with its neighbours and section comment. The new entries should not remain at the bottom of the main DAG.
3. Preserve the original section comment (same indentation as the old block) above the new entries.
4. **Prefer the nested (compact) DAG format.** `etl update` emits the *flat* form (each step a separate top-level key with a flat dep list); the loader (`etl/dag_helpers.py:_parse_dag_yaml`) also accepts the **nested** form, where the chain is declared inline and flattens to the same graph. The nested form is the team's preferred style and is usually what the archived old block already used:
   ```yaml
   data://grapher/<ns>/<v>/<short>:
     - data://garden/<ns>/<v>/<short>:
       - data://garden/regions/2023-01-01/regions
       - data://meadow/<ns>/<v>/<short>:
         - snapshot://<ns>/<v>/<short>.csv
   ```
   Convert the relocated new entries to nested while reordering, so the active and archived blocks match. Verify it parses with `.venv/bin/python -c "from etl.dag_helpers import load_dag; load_dag()"` (a malformed nesting raises).

   **When only some snapshots bumped, re-declare the unchanged inputs in the new block**, including another dataset's whole chain (meadow, garden and snapshot) that the old block declared inline. If they were declared only inside the old nested block, deleting it leaves them undeclared, and the parse check above doesn't notice. Check every step reachable from the new version, not only its direct dependencies, so a re-declared chain with a bare leaf (say, the other dataset's meadow) is caught too:
   `.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py archive <short_name>` runs this check (every step reachable from the new version must be declared), with the others of step 5.
5. Verify with `.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py archive <short_name>`; after `etl archive-dag`, `--scope` lists the archive lines that aren't this dataset's. It checks that `rg "<namespace>/<old_version>/<short_name>" dag/ -g "*.yml" | grep -v "^dag/archive"` returns nothing, and `rg "<namespace>/<new_version>/<short_name>" dag/ -g "*.yml"` shows the entries only in the main file (under the section comment), not at the bottom.
   It also reads `etl/steps/rebuilds.yml`: an entry whose steps are all archived now is finished, so delete it. Leave an entry that still lists an active step untouched, since editing it rebuilds that step.
6. Commit with `🔨🤖 Remove old <name> entries and reorder DAG` (the pre-commit hook runs `make check`).
7. Run `.venv/bin/etl archive-dag`, check the scope and commit the generated archive. Only then delete superseded step and snapshot files, keeping any files that active steps still use.

**Expect a Codex false-positive on the archive edit.** Because this step touches `dag/archive/*.yml`, Codex often flags it ("avoid updating archived DAG entries" — the AGENTS.md rule against editing archived files). This is expected: the entries are `etl archive-dag` output, which is how `CLAUDE.md` says to archive a step. Reply citing that and resolve the thread — don't revert the archive. A second recurring flag on this step: Codex warns that removing the old chain will "leave the published chart on archived variables" / "remap charts before versioning the grapher step". If the indicator upgrade already ran on staging (step 7) and the old-variable scan came back empty, reply with that verification (the remapped configs sync to production on merge) and resolve.
