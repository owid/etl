# Maintaining this skill

Read before editing any file of this skill. Nothing here is needed to run an update.

> **Paired skill — keep in sync.** [`/review-data-pr`](../../review-data-pr/SKILL.md) is the reviewer-side counterpart of this skill: it verifies the *outcomes* of the author-side steps defined here. Whenever you add, remove, or change a workflow step in this file, check whether `review-data-pr/SKILL.md` needs a matching reviewer-side check (and add it in the same commit if so). The reverse also holds — see the mirror note there. The creation-side skills [`/create-dataset`](../../create-dataset/SKILL.md) and [`/create-snapshot`](../../create-snapshot/SKILL.md) belong to the same family: they point into this file's canonical sections (§5b-bis sanity bounds, §5c harmonization audit, §6b metadata quality, §6c metadata checklist + link verification, §6d scheduled issues, and the snapshot-related Guardrails), so when one of those sections changes, check whether the create skills need a matching edit in the same commit too.
>
> **The two announcements are owned elsewhere.** [`/draft-data-update-slack-post`](../../draft-data-update-slack-post/SKILL.md) owns the internal Slack post (step 9) and `/owid-staff:draft-data-update-post` (from the `owid-staff` plugin, owid/skills-private) owns the optional public `/latest` post (step 9b). Both steps here are delegation stubs on purpose — put wording, format, and style guidance in those skills, never back into this file.

"This file" in the two notes above now means the skill as a whole: the sections they name live in the reference files that the table in [SKILL.md](../SKILL.md) lists.

## Layout and size

- [SKILL.md](../SKILL.md) is the spine: the rules that hold for the whole run, the checkpoints and the table that routes each step to its reference file. It is capped at 20,000 bytes, about what Claude Code keeps of a skill after a compaction (the first 5,000 tokens), so a resumed run still has all of it.
- [checklist.md](../checklist.md) holds the checklist items, which `scripts/progress.py` reads. Each item carries an id in brackets; keep an id when you reword its item, so an update resumed on an older `progress.md` still matches.
- `reference/` holds one file per group of steps, read at that step. New detail goes in the file of its step, not in the spine. Other skills point at steps by their id (`§5c`, `step 7`) and at sections by their title, so keep both when you move text. Those pointers name only the id or title, never a reference file: the table in SKILL.md is the one place that says which file holds a step, so a step can move between files without touching another skill.

- `scripts/` holds the stages (`update_step.py` and its `stage_*.py` modules) and the checklist tracker (`progress.py`). Mechanical procedure belongs there; the reference file keeps the rule, its reason and how to judge what the stage reports, and names the stage that runs it. The stages that only read, or write in the workbench, are in the frontmatter's `allowed-tools`; the ones that write elsewhere (`bump`, `staging`, `pr`, `archive`) are not, so each of their runs is seen. A stage change comes with its tests in `tests/test_skill_update_dataset_stages.py`, and a lesson moved into code becomes an assertion there.
- **A check that another skill owns stays in that skill.** This skill says when to run it, what to do with its findings in an update, and nothing about how it works. When such a check needs a script, the script and its tests go in the owning skill's `scripts/`, where its other callers can use it too; a stage here may print the command.
- **A stage never cuts a list without saying so.** Its report file holds every line; what it prints goes through `run_state.shorten`, which keeps the first lines of a long list and says how many more are in the file. A cut that isn't said reads as the whole list.
- **Every `gh` call goes through `run_state.gh`.** Importing `etl` loads `.env` into the process, and a `GITHUB_TOKEN` there replaces gh's own login; the helper leaves it out.
- **A check that can't run says "not checked".** When what a check reads can be turned off or be missing (a warning the step silences, a dataset that isn't built), its report says so, or computes the answer another way: an empty section must mean it looked and found nothing.
- `scripts/resume_hint.py` runs at every session start, resume and compaction (`.claude/settings.json`): it prints one line when the current branch has an open run, and nothing otherwise.

## Testing an unmerged version on a real update

- Start the session in the worktree that holds the unmerged version: `/update-dataset` loads the skill from the checkout Claude Code was launched in, so a session launched from a checkout on master runs master's skill.
- Run its scripts by absolute path from that worktree. When the data PR is rebased onto master to merge before the skill, its checkout gets master's scripts back.
- A data PR started from the skill's branch carries the skill's files. To merge it first, merge master into it, put every file outside the update back to master's version (`git checkout origin/master -- <paths>`), and check that `git diff --stat origin/master` lists only the update's files.

After editing any doc of this skill:

```bash
.venv/bin/python .claude/skills/create-static-viz/scripts/verify_docs.py --structure --skill update-dataset
# and after moving text between files, prove nothing was dropped (a ledger lists passages a script now runs):
.venv/bin/python .claude/skills/create-static-viz/scripts/verify_docs.py --against <ref-before-the-move> --skill update-dataset [--accounted <ledger>]
```

`--structure` checks the links, that every reference file is reachable from the spine, the spine's size, and that every step or section of this skill another skill points at still exists.
