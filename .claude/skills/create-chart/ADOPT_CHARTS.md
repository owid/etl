# Adopting admin charts in bulk

`SKILL.md` ("Adopting a chart that exists only in the admin") covers one chart. When many charts move
into ETL at once, `scripts/adopt_charts.py` writes their `viz://chart` steps from production and
`scripts/check_adopted_charts.py` checks the result. Each chart becomes a single chart
(`dimensions: []`, one view) defined only by `<slug_with_underscores>.config.yml`, under the namespace
of its first y indicator and on its existing `chart_config_id`, with its step added to the DAG file
passed as `--dag`.

## Chart configs hold only what is needed

A chart file carries what differs from grapher's defaults and from the indicator's own metadata, and
the chart's admin layer ends up empty: ETL is the only place the chart is defined.

`scripts/adopt_charts.py` writes the files from production and prunes them:

- `map.columnSlug` naming the chart's only y indicator;
- empty entries at the end of `map.colorScale.customNumericLabels` and `customNumericColors` (the
  admin editor writes one placeholder per map bin, and entries are matched to bins by position, so
  empty entries before a filled one stay);
- `map.colorScale.customNumericColors` when `customNumericColorsActive` is not set: grapher ignores
  the colours;
- `display` values equal to the indicator's own;
- an empty `note`, `subtitle`, `variantName`, `internalNotes`, `map.colorScale.legendDescription` or
  `customCategoryLabels` entry, unless the chart has inheritance on and its indicator sets that
  field: there the empty value is what hides the indicator's.

An empty `chartTypes` list is not a placeholder: it gives a chart with no chart tab (map only).

It also copies a `map` that `etl chart-pull` skips because its `columnSlug` is pinned to a variable
with no catalog path, leaving the pin out, and flags any other admin field the pull left out.

A field equal to the indicator's chart config can only be dropped when the chart has inheritance
enabled; with inheritance off the chart does not receive the indicator's value.

## Clearing the admin layer

A push removes from the admin layer every value the YAML also holds. What stays is exactly what was
pruned, so clear it on the branch's staging server, never on production:

```bash
.venv/bin/python .claude/skills/create-chart/scripts/check_adopted_charts.py \
    --branch <branch> --chart-id <id> [--chart-id <id> ...] --clear            # dry run
.venv/bin/python .claude/skills/create-chart/scripts/check_adopted_charts.py \
    --branch <branch> --chart-id <id> [--chart-id <id> ...] --clear --apply
```

It clears only the prunable fields and reports anything else it finds. Cleared charts show up in
Chart Diff; approval carries the cleared layer to production after merge. A chart with nothing left
to clear does not appear there.

## While the charts are in review

- **Don't save an adopted chart in the admin editor.** A save writes values back into the admin layer
  (the whole `dimensions` list, for one), where they override ETL. The editor's unlink icons fall
  back to the indicator's defaults, not to the chart's ETL file. To change a chart, edit its YAML.
- **Leave inheritance as it is in production.** Switching it on pulls in the indicator's values for
  every field the chart doesn't set; switching it off again writes those values into the admin layer.
- Chart Diff's "won't show some ETL edits … (inheritance is off for this chart)" is a false alarm
  when the field is set in the chart's own YAML: that layer applies with or without inheritance.

## Checks before asking for review

Run the same script without `--clear`. Every chart should be in ETL, with an empty admin layer, and
differ from production only in the pruned fields. Then `etl chart-pull <config> --env <branch>`
reports `in sync`.

Name in the PR the charts whose map was pinned to an old variable: clearing the pin makes the map
fall back to the chart's indicator, which is worth a look.

## Working in chunks

- Split a large set into chunks of 20 to 30 charts, one PR each, grouped so that a review covers
  related charts.
- Stack the PRs. On a stacked branch's staging server, push and clear the charts of the chunks below
  it too, so that they match production once those chunks merge.
- A step of another chunk is named in full on the `etlr` command line: a namespace pattern such as
  `viz://chart/un/latest/` also runs unrelated charts.
- A private grapher dataset is a `data-private://` dependency (the adoption script handles it).
