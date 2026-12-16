# Finalizing a static viz

> Read when the user says the chart is done, and before **every** review request, export or upload.
> Part of [`/create-static-viz`](../SKILL.md); the spine has the step order. A sketch that has no
> `viz://static` step yet is finalized in [SKETCHING.md](SKETCHING.md) §7 first, then here.

The checks in Step 5 ran on the texts as they were before Figma. Every round of edits after that (a note
shortened for mobile, a number rounded, an axis closed at another value) writes words nobody has checked,
and each one looks too small to check on its own. So the checks run again here, on what will be published.

**Do it in this order**, since each item can change the next:

1. **Make the step and the frames say the same thing.** Port every text and layout change made in Figma
   into the step ([WRITING-THE-STEP.md](WRITING-THE-STEP.md) → *Porting a designer's rework*), render it
   again, and compare each frame's texts with the step's, word by word.
2. **List what is unchecked:**

   ```bash
   .venv/bin/python .claude/skills/create-static-viz/scripts/chart_texts.py <step>.py
   ```

   It reads every frame's SVG, because the mobile frame has wording of its own, and marks each text
   changed since the last recorded check. If the data changed since then, treat every text as unchecked.
3. **Recompute every claim in the unchecked texts from the snapshot, not through the step's code.** The
   step's own assertions share its mistakes. Include what a short text implies: "over" or "about" beside
   a rounded number, "the highest", a day or year a share is reached by, the period in the subtitle.
4. **Run the text checks again** on the unchecked texts, as two background agents in one message:
   `/fact-check-dataset` (its chart-texts context, with the script's listing as the strings file) and
   `/check-metadata-style`. Run `codespell` on the step's folder yourself. Where a change only rewords
   a claim already verified, item 3 and the style check are enough: say that is what was done.
5. **Run the Figma checks on each frame**, after its last edit: `/owid-staff:create-figma-chart` →
   **finalize**, with the frame's link. A check that ran before the last edit doesn't count.
6. **Update everything that repeats the chart**: the step's docstring (Step 8), the PR body, the exported
   PNGs, any review comment drafted but not posted, the alt text and static viz description, and the
   corrections proposed for the pages that show it. Those texts make claims too, so items 3 and 4
   cover them as well.
7. **Fix what failed, then start again at item 1** for the texts that changed.
8. **Record the check**, only once items 3 and 4 have passed for every text:

   ```bash
   .venv/bin/python .claude/skills/create-static-viz/scripts/chart_texts.py <step>.py --record "<what checked them>"
   ```

Then report it in plain words: what was checked and against what, what was fixed, and what nobody checked.

**After finalizing, an edit opens it again.** Make the change, run `chart_texts.py`, and say in the same
reply which texts are now unchecked, offering to check them. Don't ask for a review, or say the chart has
been fact-checked, while the script still lists one.
