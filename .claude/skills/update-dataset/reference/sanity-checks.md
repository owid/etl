# Steps 5b and 5b-bis: sanity checks

Done when: checklist item `[5b]` is closed with evidence (`scripts/progress.py check <short_name>`).

## 5b) Review sanity-checks output (only if step 1d catalogued any)

Handling depends on the form catalogued in step 1d.

**Function form with a log-control flag** (e.g. `SHOW_SANITY_CHECK_LOGS`, `DEBUG`): `.venv/bin/python .claude/skills/update-dataset/scripts/update_step.py checks <short_name> sanity` does steps 1, 2 and 4 (it turns the flags back off even when the run fails) and lists the log lines that report findings, for step 3.
1. Flip the flag to `True` at the top of the garden step file.
2. Re-run the garden step, capturing output:
3. Review the log: scan for `AssertionError`, `error`, `warning`, `dropped`, outliers flagged by country/year, unexpected totals. Surface actionable findings in the PR description under a "Sanity-check findings" collapsed section.
4. **Revert the flag to its original value** (usually `False`) before committing. Verify with `git diff` that the garden file has no unintended changes.

**Function form with no flag, or inline `# Sanity check(s)` comment blocks**:
1. Read each catalogued block (pull 5–15 lines of context around the hit) to understand what invariant is being tested.
2. Important: a sanity check can enforce its finding either by **raising** (`assert`, `raise`) or by **logging** (`paths.log.warning`, `.critical`, even `.fatal`). Logging variants do NOT fail the step — so "step 5 passed" is not proof that every invariant held. If the block uses logging, re-run the step and scan stdout/stderr for the relevant keywords; don't trust the exit code alone.
3. For non-trivial invariants (monotonicity, totals, bounds), also spot-check qualitatively against the fresh garden output via a short `.venv/bin/python` snippet.
4. Record any anomalies under "Sanity-check findings" in the PR description. No log artifact to keep here since the step's own output is the evidence.

In either form: if sanity_checks raise `AssertionError` on the new data, stop and decide with the user whether the assertion needs a threshold bump, whether upstream data genuinely broke, or whether the invariant is obsolete. If the check only *logs*, treat a new/expanding set of warnings the same way — they're the signal the sanity check was written to produce.

**Watch for silent-delete patterns.** Some sanity_checks functions also mutate the table — e.g. `world_bank_pip`'s `sanity_checks` drops rows that fail invariants and reports the count via the log-control flag. With the flag off the deletions still happen; the reviewer just never learns which rows disappeared. When reading a sanity_checks function, scan for `drop`, `filter`, `tb = tb[...]` — anything that removes rows — and list every deletion in the PR body, not just the warning counts. If the deletion seems newly applicable to upstream fixes (e.g. the row should no longer be anomalous in the new release), that's a candidate for removing the workaround entirely.

## 5b-bis) Recommend sanity checks when the garden step lacks them (or lacks value bounds)

Runs after the garden step is built. Two triggers:
- Step 1d catalogued **no** sanity checks and the garden step does more than a straight load-and-format (harmonization, column drops/renames, aggregations, derivations) — recommend adding `sanity_check_inputs` / `sanity_check_outputs`. A Codex review will flag this anyway; better to handle it during the update.
- The step **has** checks but you can spot missing value-bound coverage of the kinds below — suggest the additions.

**Ground every threshold in the built data before writing it.** Run `min`/`max`/`nunique`/`value_counts` per indicator on the built garden table first — never write plausible-sounding bounds. The classic trap: "% of GDP" indicators look like percentages but legitimately exceed 100 (debt and expenditure can reach several hundred percent of GDP in crisis years). A blind 0–100 assert fails the build on day one.

**Suggested checks by indicator type** (propose the applicable ones, not all):
| Indicator type | Check |
|---|---|
| Share / proportion | values in [0, 1] |
| Percentage of a whole | values in [0, 100] |
| "% of GDP" and similar ratios | non-negative for levels (revenue, spending, debt); can exceed 100 — verify against data before capping. Where a ≤100 bound *mostly* holds, enforce it with a **documented exception set** (e.g. PFMH expenditure ≤ 100 outside `{Equatorial Guinea, Kuwait, Kiribati}` — each with a comment explaining why it's legitimate) so a new country crossing the line fails for review |
| Balances, growth rates, interest rates | can legitimately be negative — do NOT impose ≥ 0 |
| Mutually exclusive share categories | components sum to 100% (or 1) per (country, year), within a small rounding tolerance (e.g. `abs(sum - 100) < 0.1`) — first verify against the data that the source's categories are actually exhaustive (some breakdowns ship without an "other" remainder, or only for a subset of rows) |
| Categorical flags / codes | exact value set (e.g. `<= {0, 1}`) and non-null |
| Input schema | set-equality on expected columns — catches the next source rename (e.g. `debt` → `d`) with a clear message |
| Coverage | country-count floors (≥ previous version); a drop is usually a parsing/mapping regression — re-audit before bumping the constant |
| Composite sums of optionally-reported components | never a bare `.sum(axis=1)` — it fabricates zeros on rows where the source reports **no** component (and hands the whole total to any remainder derived by subtraction). But don't jump to `min_count=len(components)` either: ground the rule in per-year reporting counts first — when component coverage widens over time (a category only exists from year X), requiring all components can wipe most of the series. The robust pattern is `min_count=1` plus a withdrawn-component rule: a component reported by someone last year and by nobody this year marks a partially-published year — null the aggregate there. That rule is release-level by design (it catches a producer publishing without a component table); if one entity's component can plausibly go missing while others still report it, also compare component presence per aggregation key, accepting the false positives genuinely ragged reporting will add. And a component that vanishes for good is a schema retirement — shrink the expected component set rather than treating the year as partially published. |
| A producer's own group totals | compare each group with its members **by value, not by count**, for the latest year: which members are missing, and what share of last year's total they gave. Half the members can hold a third of the total, or nearly all of it. Null the group's total when the missing share is above a threshold grounded in earlier years. `checks groups` (`update_step.py checks <short_name> groups`) makes the comparison on the built garden tables for the groups the producer defines in `regions.yml`, and `--group "<name>"` for any other there; groups that aren't in `regions.yml` are compared by hand |
| Ratios of a group (per person, share of income) | the denominator covers the same members as the numerator: a total of every member over the population of those that reported, or the reverse, is off by a multiple |
| Several tables of one producer | the same quantity agrees where two tables carry it (totals against a breakdown, aggregates against detailed records). A wrong value that looks plausible inside its own table shows here |
| Deflated ("real"/"constant") series | the deflator must cover **every** period of the nominal series — a `how="left"` merge silently yields a NaN tail that ends the real series early when the deflator lags; also assert the base-period row (prefer the producer's own annual-average row, e.g. BLS's M13) exists |

Implementation conventions: constants at the top, `run()` first, check functions **below** `run()`; `sanity_check_inputs(tb)` right after loading meadow, `sanity_check_outputs(tb)` right before `paths.create_dataset(...)`; plain `assert` with messages that name the offending values. Reference example: [`imf/2026-06-12/public_finances_modern_history.py`](../../../../etl/steps/data/garden/imf/2026-06-12/public_finances_modern_history.py).

**`sanity_check_outputs` runs *before* `tb.format(...)`, so column names are still as the code produced them — `format()` lowercases/underscores them afterward.** If the step builds columns like `f"{col}_{status}_pop"` where `status` is `"Legal"`/`"Illegal"`/`"missing"`, the pre-format columns are `status_Legal_pop` (mixed case), not `status_legal_pop`. Select such columns case-robustly (e.g. `[c for c in tb.columns if c.endswith("_pop")]` then filter on `c.lower()`), or you'll get a `KeyError` that only surfaces at runtime. Keep update-specific facts (e.g. "country X is Legal in year Y") out of the committed checks — verify those via the garden diff at update time so the checks stay valid across future releases.

**Negative-test the checks**: after the step passes on real data, simulate each failure mode (rename a column, corrupt a flag, push a value out of bounds) and confirm the matching assertion fires — a check that never trips is untested code.

## Guardrails and tips

- **Guard silent catch-all buckets with an assert.** A lookup that routes labeled source values into an *existing* fallback category ("requirement unknown", "other") degrades silently when the source adds a new label — the row lands in the fallback and nothing fires (unlike unmapped values that leak as *new* categories, which metadata validation catches). Assert `observed labels ⊆ map keys`, letting only genuinely-blank values reach the fallback.
- **A hard-coded correction must fail when the data under it changes.** Give its `expect` guard a narrow range around the current raw value, on both sides. A one-sided limit still passes after a new release, a new base year or the producer's own fix.
