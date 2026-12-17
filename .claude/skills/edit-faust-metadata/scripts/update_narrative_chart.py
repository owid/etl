"""Show and fix a stale narrative chart on the branch's STAGING server (never production: same guard as
`update_chart_config.py`).

A narrative chart stores a patch over its parent (a chart, or a multidim view) and the result of merging both. It goes
stale in three ways, and each has its option:

- it shows the parent's old text, because the merge is only redone when the narrative chart itself is saved:
  `--refresh` saves it unchanged;
- its patch holds a copy of the parent's old text: `--reset <field>` drops the copy, so it follows the parent again;
- its patch names an indicator of an old version: `--remap <old id>=<new id>`, to the one the parent uses now.

While it names an indicator the parent doesn't use, its data is old too, and the parent's text would describe other data:
`--refresh`, `--reset` and any save that would bring that text in are refused until `--remap`, which brings the data and
the text up to date together.

`--set` and `--set-json` write something of its own (a new title, a `maxTime` that keeps a dated claim true).

    update_narrative_chart.py --branch <b> --id 81                          # what is pinned, and what is stale
    update_narrative_chart.py --branch <b> --id 81 --refresh
    update_narrative_chart.py --branch <b> --id 81 --reset subtitle --reset "unit (indicator 1234)"
    update_narrative_chart.py --branch <b> --id 81 --remap 1100=1234 --set title='...' --set-json maxTime=2024

Every option prints the change and stops there with `--dry-run`. The script edits the stored patch, never the merged
config: saving that one back would pin the old text it holds. After saving, it reads the chart again and fails if the
result isn't the expected one.

Every option can change what readers see, `--refresh` too: the parent's new text may not fit the chart's own framing (a
title that says "the last 15 years"). Show the user the `--dry-run` and ask first.
"""

from __future__ import annotations

import argparse
import copy
import json
import re
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

from update_chart_config import (  # noqa: E402
    AdminAPI,
    _navigate,
    current_branch,
    get_container_name,
    get_value,
    guarded_staging_env,
    parse_assignment,
)

from apps.indicator_upgrade.upgrade import (  # noqa: E402
    FAUST_DISPLAY_NUMERIC_FIELDS,
    FAUST_DISPLAY_TEXT_FIELDS,
    FAUST_FIELDS,
    _find_stale_faust_overrides,
)
from etl.indicator_upgrade.indicator_update import (  # noqa: E402
    collect_variable_ids_from_narrative_config,
    update_narrative_chart_config,
)

# Fields the server always writes into the patch, from the config it receives or Grapher's defaults (grapher's
# `NARRATIVE_CHART_PROPS_TO_PERSIST`). Leaving one out gives the default, not the parent's value.
ALWAYS_IN_PATCH = {
    "chartTypes", "tab", "selectedEntityNames", "selectedEntityColors", "minTime", "maxTime", "focusedSeriesNames", "map",
}  # fmt: skip
# Fields of the parent the server leaves out of the merge (grapher's `NARRATIVE_CHART_PROPS_TO_OMIT`).
PARENT_ONLY = {"id", "slug", "version"}
DISPLAY_FIELDS = {**FAUST_DISPLAY_TEXT_FIELDS, **FAUST_DISPLAY_NUMERIC_FIELDS}
OF_INDICATOR = re.compile(r"(?P<label>.+) \(indicator (?P<id>\d+)\)$")
ABSENT = "<none>"


def outdated_fields(full: dict, patch: dict, parent: dict) -> list[str]:
    """The text fields the narrative chart takes from its parent but still shows in an older version."""
    return [
        field for field in FAUST_FIELDS if field not in patch and (full.get(field) or "") != (parent.get(field) or "")
    ]


def foreign_indicators(patch: dict, parent: dict) -> list[int]:
    """The indicators the narrative chart draws that its parent doesn't use."""
    return sorted(
        collect_variable_ids_from_narrative_config(patch) - collect_variable_ids_from_narrative_config(parent)
    )


def reset(patch: dict, parent: dict, field: str) -> None:
    """Make `field` follow the parent again. `field` is a config path, or a label of the stale-text report
    (`unit (indicator 1234)`)."""
    match = OF_INDICATOR.match(field)
    if match:
        key = DISPLAY_FIELDS.get(match["label"])
        mine, theirs = (
            next((d for d in c.get("dimensions", []) if d.get("variableId") == int(match["id"])), None)
            for c in (patch, parent)
        )
        if key is None or mine is None or theirs is None:
            raise SystemExit(f"Can't reset {field!r}: no such display field, or the parent doesn't use that indicator.")
        # Dimensions are stored whole in the patch, so the parent's value is copied, not inherited.
        value = (theirs.get("display") or {}).get(key)
        display = mine.setdefault("display", {})
        display.pop(key, None)
        if value is not None:
            display[key] = value
        return
    if get_value(patch, field) is None:
        raise SystemExit(f"{field!r} isn't pinned, so it already follows the parent. Does it need --refresh?")
    value = get_value(parent, field)
    node, key = _navigate(patch, field)
    if field.split(".")[0] in ALWAYS_IN_PATCH and value is not None:
        node[key] = copy.deepcopy(value)
    else:
        del node[key]


def edited(patch: dict, parent: dict, args: argparse.Namespace) -> dict:
    new = copy.deepcopy(patch)
    if args.remap:
        mapping = {}
        for pair in args.remap:
            old, _, target = pair.partition("=")
            if not (old.isdigit() and target.isdigit()):
                raise SystemExit(f"--remap expects <old id>=<new id>, got {pair!r}")
            mapping[int(old)] = int(target)
        missing = set(mapping) - collect_variable_ids_from_narrative_config(patch)
        if missing:
            raise SystemExit(f"Not pinned by this narrative chart: {sorted(missing)}")
        foreign = set(mapping.values()) - collect_variable_ids_from_narrative_config(parent)
        if foreign:
            raise SystemExit(
                f"The parent doesn't use {sorted(foreign)}: a narrative chart is a view of its parent, so remap to one "
                f"of the parent's indicators, {sorted(collect_variable_ids_from_narrative_config(parent))}."
            )
        new = update_narrative_chart_config(new, mapping)
    for field in args.reset:
        reset(new, parent, field)
    for assignment in args.sets + args.set_jsons:
        path, raw = parse_assignment(assignment)
        try:
            value = json.loads(raw) if assignment in args.set_jsons else raw
        except json.JSONDecodeError as e:
            raise SystemExit(f"--set-json value for '{path}' is not valid JSON: {e}") from e
        node, key = _navigate(new, path)
        node[key] = value
    return new


def merged(parent: dict, patch: dict) -> dict:
    """The config the server will store: the patch over the parent, without what identifies the parent."""
    result = {key: value for key, value in parent.items() if key not in PARENT_ONLY}
    for key, value in patch.items():
        both = isinstance(value, dict) and isinstance(result.get(key), dict)
        result[key] = merged(result[key], value) if both else value
    return result


def seen(config: dict) -> dict[str, Any]:
    """The text readers see in a merged config, and its indicators."""
    result: dict[str, Any] = {field: config.get(field) or None for field in FAUST_FIELDS}
    result["indicators"] = sorted(d["variableId"] for d in config.get("dimensions", []))
    return result


def status(chart: dict) -> list[str]:
    full, patch, parent = chart["configFull"], chart["configPatch"], chart["parentConfigFull"]
    own = sorted(set(patch) - {"$schema", "dimensions"})
    lines = [
        f"Narrative chart {chart['id']} ({chart['name']}); its parent is a {chart['parentType']}.",
        f"Pinned: {', '.join(own)}",
    ]
    theirs = collect_variable_ids_from_narrative_config(parent)
    foreign = foreign_indicators(patch, parent)
    for variable in foreign:
        lines.append(f"- indicator {variable} isn't one of the parent's ({sorted(theirs)}): --remap {variable}=<id>")
    for field, mine, parents in _find_stale_faust_overrides(patch, parent):
        lines += [f'- copy of an older {field}: --reset "{field}"', f"    here:   {mine}", f"    parent: {parents}"]
    for field in outdated_fields(full, patch, parent):
        lines += [
            f"- still shows the parent's old {field}: {'comes with the --remap' if foreign else '--refresh'}",
            f"    here:   {full.get(field) or ABSENT}",
        ]
        lines.append(f"    parent: {parent.get(field) or ABSENT}")
    return lines if len(lines) > 2 else [*lines, "Nothing stale."]


def changes(before: dict, after: dict) -> list[str]:
    lines = []
    for key in sorted(set(before) | set(after)):
        if before.get(key) != after.get(key):
            old, new = (
                json.dumps(c[key], ensure_ascii=False) if c.get(key) is not None else ABSENT for c in (before, after)
            )
            lines += [f"  {key}:", f"    before: {old}", f"    after:  {new}"]
    return lines


def update(api, chart_id: int, args: argparse.Namespace) -> list[str]:
    """Edit one narrative chart, or show it when no edit is asked for."""
    chart = api.get_narrative_chart(chart_id)
    if not (args.refresh or args.reset or args.remap or args.sets or args.set_jsons):
        return status(chart)
    full, patch, parent = chart["configFull"], chart["configPatch"], chart["parentConfigFull"]
    new = edited(patch, parent, args)
    left = foreign_indicators(new, parent)
    # Any save takes the parent's current text, so an edit of something else would bring it in too.
    if left and (args.refresh or args.reset or args.remap or outdated_fields(full, new, parent)):
        raise SystemExit(
            f"Narrative chart {chart_id} would draw {left}, which the parent doesn't use, under the parent's text about "
            f"other data: --remap each to one of the parent's, {sorted(collect_variable_ids_from_narrative_config(parent))}."
        )
    result = merged(parent, new)
    expected = seen(result)
    lines = [
        f"Narrative chart {chart_id} ({chart['name']})",
        "What readers see:",
        *(changes(seen(full), expected) or ["  no change"]),
    ]
    rest = [{k: v for k, v in c.items() if k not in FAUST_FIELDS and k != "$schema"} for c in (full, result)]
    others = changes(*rest)
    lines += ["Other settings (the parent's newer ones come along too):", *others] if others else []
    for field, mine, parents in _find_stale_faust_overrides(new, parent):
        lines += [
            f'Still a copy of an older {field}: {mine!r}, where the parent says {parents!r}. Add --reset "{field}".'
        ]
    if args.dry_run:
        return [*lines, "--dry-run: nothing saved."]

    api.update_narrative_chart(chart_id, new)
    after = api.get_narrative_chart(chart_id)
    wrong = changes(expected, seen(after["configFull"]))
    if wrong:
        raise SystemExit("\n".join([*lines, "Saved, but the chart isn't as expected:", *wrong]))
    lines.append("Saved on staging, and read back as expected.")
    if chart["parentType"] == "chart":
        lines.append(
            "It reaches production only along with its parent: the parent chart needs a change of its own in this PR, with "
            "its Chart Diff approved. Otherwise make the same edit in the production admin after the merge, and keep it in "
            "the PR's open items until then."
        )
    else:
        lines.append(
            "Its parent is a multidim view, which chart-sync doesn't carry: make the same edit in the production admin "
            "after the merge, and keep it in the PR's open items until then."
        )
    return lines


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--branch", default=None, help="Work branch (defaults to current git branch)")
    parser.add_argument("--id", dest="ids", type=int, action="append", required=True, help="repeatable, with --refresh")
    parser.add_argument(
        "--refresh", action="store_true", help="save it unchanged, so it takes the parent's current text"
    )
    parser.add_argument(
        "--reset", action="append", default=[], metavar="FIELD", help="follow the parent again (repeatable)"
    )
    parser.add_argument("--remap", action="append", default=[], metavar="OLD=NEW", help="indicator ids (repeatable)")
    parser.add_argument("--set", dest="sets", action="append", default=[], help="key=string value (repeatable)")
    parser.add_argument("--set-json", dest="set_jsons", action="append", default=[], help="key=JSON value (repeatable)")
    parser.add_argument("--dry-run", action="store_true", help="print the change and stop before saving")
    args = parser.parse_args(argv)
    if len(args.ids) > 1 and (args.reset or args.remap or args.sets or args.set_jsons):
        raise SystemExit("Several --id only go with --refresh, or to show them: the other edits are for one chart.")

    branch = args.branch or current_branch()
    env = guarded_staging_env(branch)
    print(f"Target: {env.admin_api} (staging-site container: {get_container_name(branch)})")
    api = AdminAPI(env)
    for chart_id in args.ids:
        print("\n" + "\n".join(update(api, chart_id, args)))
        print(f"Edit page: http://{get_container_name(branch)}/admin/narrative-charts/{chart_id}/edit")


if __name__ == "__main__":
    main()
