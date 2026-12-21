"""Stage `checks` (steps 5b, 5c, 5d): what the step's own checks say, and the country harmonization audit.

    update_step.py checks <short_name> sanity          # 5b: logs of the sanity checks 1d catalogued
    update_step.py checks <short_name> harmonization   # 5c: the six-section audit, with its verdict
    update_step.py checks <short_name> regions         # 5d: the producer's sets in regions.yml
    update_step.py checks <short_name> groups          # 5b-bis: the producer's group totals against their members

`sanity` turns on each log-control flag the 1d catalog found in the new garden step, re-runs the step (`etlr --force
--only`), turns the flags off again (always, even when the run fails) and lists the log lines that report findings:
warnings, drops, outliers, failed assertions. A green run isn't proof the invariants held: checks that log instead of
raising pass silently. Output: `sanity_checks.log` and `sanity_checks.md`.

`harmonization` re-runs the garden step into `harmonization.log`, reads its three harmonization warnings (missing
and unused mappings, unknown excluded entries), validates every `.countries.json` target and every entity in the built
garden tables against the canonical set (the latest regions dataset plus the latest World Bank income groups), flags
"(Provider)"-suffixed targets as provider regions not yet in `regions.yml` (`/add-provider-regions`), and audits
`.excluded_countries.json` (canonical entries dropped; an empty file to delete, and whether the step loads it by
explicit path, which then fails). A warning the step turns off (`warn_on_unused_countries=False` and the like) can't
appear in the log: the audit computes the unused mappings and unknown exclusions itself from the meadow tables, or
says "not checked". Findings the old version already had (the same target in its `.countries.json`, entity in its
garden output, or excluded entry) were accepted in earlier updates: they are counted, listed at the end of the file,
and don't stop the update. It writes `harmonization_audit.md`, listing every flagged entity, and says whether to stop
and decide with the user.

`regions` lists the sets in `regions.yml` that this dataset's producer defines (membership sets included), with the
reference page and `# NOTE:` of each, for the drift check.

`groups` compares, in the built garden tables, each group of those sets with the sum of its members: which members are
missing from the latest period and what share of the earlier total they gave, and the earlier periods that don't add
up. `--group "<name>"` adds any other group of `regions.yml`. Output: `group_totals.md` (`group_totals.py` has the
rules).

Left to judgment: what each sanity finding means, the triage of each flagged entity (typo, alias, custom aggregate),
and whether a provider's regions drifted (reference/sanity-checks.md, reference/harmonization.md).
"""

from __future__ import annotations

import argparse
import ast
import json
import os
import re
import subprocess
import sys
from pathlib import Path

import pandas as pd
from run_state import ROOT, need, previous_file, read_run, shorten, step_uri, workbench

WARNINGS = {
    "missing": re.compile(r"\d+ missing values in mapping\."),
    "unused": re.compile(r"\d+ unused values in mapping\."),
    "unknown_excluded": re.compile(r"Unknown country names in excluded countries file:"),
}
# Log lines that report something the step did to the data or found in it, whatever their level: a check that sets
# values to missing says so at info level.
FINDING = re.compile(
    r"warning|error|critical|outlier|assertionerror|sanity|mismatch|inconsisten|negative|"
    r"drop(?:ped|ping|s)?\b|remov\w+|exclud\w+|discard\w+|replac\w+|blank\w*|"
    r"set(?:ting)? to (?:nan|missing|null|none)|missing values|not equal|differ",
    re.I,
)
# The functions that harmonize names, and the arguments of theirs that turn a warning off, or its entity list: the log
# then can't report that section.
HARMONIZERS = {"harmonize_names", "harmonize_countries"}
SILENCERS = {
    "missing": ("warn_on_missing_countries", "show_full_warning"),
    "unused": ("warn_on_unused_countries", "show_full_warning"),
    "unknown_excluded": ("warn_on_unknown_excluded_countries", "show_full_warning"),
}
# The heading under which the audit lists what the old version already had; the terminal and the PR body stop there.
CARRIED = "## Carried over from"
# How the reason of a section the audit filled itself starts.
COMPUTED = "computed"
PROVIDER_SUFFIX = re.compile(r"\([\w .&-]+\)$")
REGIONS_YML = ROOT / "etl/steps/data/garden/regions/2023-01-01/regions.yml"
SECTIONS = [
    ("missing", "Missing in mapping"),
    ("unused", "Unused mappings"),
    ("unknown_excluded", "Unknown excluded entries"),
    ("targets_not_canonical", "Targets not in OWID's canonical regions or income groups"),
    ("excluded_canonical", "Excluded entries matching canonical regions"),
    ("output_not_canonical", "Garden output entities not in OWID's canonical regions or income groups"),
]
# Sections that stop the update until the user decides.
STOP = {"missing", "targets_not_canonical", "output_not_canonical", "excluded_canonical"}


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="update_step.py checks", description=__doc__)
    parser.add_argument("short_name")
    parser.add_argument("what", choices=["sanity", "harmonization", "regions", "groups"])
    parser.add_argument("--no-rerun", action="store_true", help="harmonization: read the existing harmonization.log")
    parser.add_argument("--group", action="append", default=[], help="groups: also compare this group of regions.yml")
    args = parser.parse_args(argv)
    run = read_run(args.short_name)
    return {"sanity": sanity, "harmonization": harmonization, "regions": regions, "groups": groups}[args.what](
        run, args
    )


def garden_step(run: dict) -> Path:
    namespace, new, short_name = need(run, "namespace", "new_version", "short_name")
    return ROOT / f"etl/steps/data/garden/{namespace}/{new}/{short_name}"


def run_garden(run: dict, log: Path) -> int:
    """Run the garden step into `log`, with `PREFER_DOWNLOAD=0` whatever `.env` says: with it on, `etlr` can fetch the
    published build instead of running the step, and a log without warnings would read as a clean check."""
    uri = step_uri(run, "garden")  # a private dataset's step is data-private://
    result = subprocess.run(
        [str(ROOT / ".venv/bin/etlr"), uri, "--force", "--only"],
        capture_output=True,
        text=True,
        cwd=ROOT,
        env={**os.environ, "PREFER_DOWNLOAD": "0"},
    )
    log.write_text(result.stdout + result.stderr)
    return result.returncode


# 5b


def sanity(run: dict, args) -> int:
    from stage_bump import LOG_FLAG, sanity_in

    folder = workbench(run["short_name"])
    script = garden_step(run).with_suffix(".py")
    if not script.exists():
        sys.exit(f"No {script.relative_to(ROOT)}: is the garden step a package? Turn its flags on by hand.")
    if not sanity_in(script):
        text = (
            "# Sanity checks on the new data (5b)\n\n- The garden step has no sanity checks, so nothing ran: 5b is N/A "
            "for that reason. Add the checks this data needs (5b-bis, reference/sanity-checks.md).\n"
        )
        (folder / "sanity_checks.md").write_text(text)
        print(text)
        return 0
    original = script.read_text()
    flags = sorted({m.group("flag") for m in LOG_FLAG.finditer(original) if m.group(2) == "False"})
    log = folder / "sanity_checks.log"
    try:
        script.write_text(set_flags(original, flags, True))
        code = run_garden(run, log)
    finally:
        script.write_text(original)
    findings = [line for line in log.read_text().splitlines() if FINDING.search(line)]
    lines = ["# Sanity checks on the new data (5b)", ""]
    lines.append(
        f"- Flags turned on for the run and back off: {', '.join(flags) or 'none (the checks run on every build)'}."
    )
    lines.append(f"- The garden step {'failed' if code else 'ran'} (exit {code}); full log in {log.name}.")
    logged = [line for line in log.read_text().splitlines() if line.strip()]
    lines.append(
        f"- Lines reporting findings ({len(findings)} of the {len(logged)} lines logged; read the rest in {log.name}):"
    )
    lines += [f"  - {line.strip()}" for line in findings]
    report = "\n".join(lines)
    (folder / "sanity_checks.md").write_text(report + "\n")
    print(shorten(report, folder / "sanity_checks.md", 60))
    print("\nLeft to judgment (reference/sanity-checks.md): what each finding means; report them in the PR body.")
    return 0


def set_flags(text: str, flags: list[str], value: bool) -> str:
    for flag in flags:
        text = re.sub(rf"^({re.escape(flag)}\s*=\s*)(True|False)\b", rf"\g<1>{value}", text, count=1, flags=re.M)
    return text


# 5c


def harmonization(run: dict, args) -> int:
    folder = workbench(run["short_name"])
    log = folder / "harmonization.log"
    if not args.no_rerun:
        if run_garden(run, log):
            print(f"The garden step failed: read {log} and fix it first.")
            return 1
    step = garden_step(run)
    countries = step.with_suffix(".countries.json")
    if not countries.exists() and not garden_entities(run):
        report = (
            "# Harmonization audit (5c)\n\n**Verdict:** N/A: the garden tables have no `country` column and the step "
            "no `.countries.json`, so there is nothing to harmonize. Close 5c as N/A with this reason."
        )
        (folder / "harmonization_audit.md").write_text(report + "\n")
        print(report)
        return 0
    audit = {key: [] for key, _ in SECTIONS}
    audit.update(log_warnings(log.read_text() if log.exists() else ""))

    canonical, aggregates, notes = canonical_names()
    mapping = json.loads(countries.read_text()) if countries.exists() else {}
    audit["targets_not_canonical"] = targets_not_canonical(mapping, canonical)
    excluded_file = step.with_suffix(".excluded_countries.json")
    excluded = json.loads(excluded_file.read_text()) if excluded_file.exists() else []
    code = step.with_suffix(".py").read_text() if step.with_suffix(".py").exists() else ""
    not_checked = silenced_sections(audit, code, mapping, excluded, source_names(run))
    if excluded_file.exists():
        audit["excluded_canonical"] = sorted(set(excluded) & canonical)
        if not excluded:
            explicit = "excluded_countries_file=paths.excluded_countries_path" in step.with_suffix(".py").read_text()
            notes.append(
                f"{excluded_file.name} is empty: delete it"
                + (
                    " and drop `excluded_countries_file=paths.excluded_countries_path` from the step (it would fail)"
                    if explicit
                    else ""
                )
            )
    audit["output_not_canonical"] = sorted(garden_entities(run) - canonical)
    # What the old version already had leaves the audit here, so the notes below are about what is new.
    carried = carried_over(audit, *old_version_state(run))
    provider = [t["target"] for t in audit["targets_not_canonical"] if PROVIDER_SUFFIX.search(t["target"])]
    if provider:
        notes.append(
            "targets that look like a provider's regions not yet in regions.yml (judge each by name; for a provider's "
            f"regions, offer /add-provider-regions): {', '.join(provider)}"
        )
    in_aggregates = sorted(set(audit["excluded_canonical"]) & aggregates)
    if in_aggregates:
        notes.append(f"excluded entries that are continents or aggregates: {', '.join(in_aggregates)}")

    report = render_audit(audit, notes, not_checked, carried, run.get("old_version"))
    path = folder / "harmonization_audit.md"
    path.write_text(report + "\n")
    print(shorten(report.split(CARRIED)[0].rstrip(), path))
    print(f"\nWritten to {path}. Triage: reference/harmonization.md (5c).")
    return 0


def silenced_sections(audit: dict, code: str, mapping: dict, excluded: list, names: set[str] | None) -> dict[str, str]:
    """For each warning the step turns off, fill its section from the source names instead, or say why it isn't
    checked: {section: reason}. A warning that is off never reaches the log, so an empty section there proves nothing."""
    not_checked = {}
    for key, arguments in SILENCERS.items():
        match = silenced_by(code, arguments)
        if not match:
            continue
        off = f"the step passes {match}, so the log can't list them"
        if key == "missing":
            not_checked[key] = off
        elif names is None:
            not_checked[key] = f"{off}, and no meadow dataset is built to compute them from"
        else:
            entries = mapping if key == "unused" else excluded
            audit[key] = sorted(e for e in entries if e not in names)
            not_checked[key] = (
                f"{COMPUTED}, since {off}: the entries that appear in no text column of the meadow tables"
            )
    return not_checked


def silenced_by(code: str, arguments: tuple[str, ...]) -> str | None:
    """How the step turns a harmonization warning off, or None when every harmonization call leaves it on. Only the
    harmonization calls are read: other helpers (`add_per_capita`) take arguments of the same name."""
    calls = [
        node
        for node in ast.walk(ast.parse(code))
        if isinstance(node, ast.Call)
        and (node.func.attr if isinstance(node.func, ast.Attribute) else getattr(node.func, "id", "")) in HARMONIZERS
    ]
    off = [
        keyword.arg
        for call in calls
        for keyword in call.keywords
        if keyword.arg in arguments and isinstance(keyword.value, ast.Constant) and keyword.value.value is False
    ]
    if not off:
        return None
    some = f" in {len(off)} of its {len(calls)} harmonization calls" if len(off) < len(calls) else ""
    return f"`{off[0]}=False`{some}"


def source_names(run: dict) -> set[str] | None:
    """Every value of the text columns of the meadow dataset's tables, or None when it isn't built: the names the
    harmonization could have been given."""
    from owid.catalog import Dataset

    path = ROOT / f"data/meadow/{run['namespace']}/{run['new_version']}/{run['short_name']}"
    if not (path / "index.json").exists():
        return None
    names: set[str] = set()
    ds = Dataset(path)
    for table in ds.table_names:
        tb = ds.read(table, reset_index=True, safe_types=False)
        for column in tb.columns:
            names |= text_values(pd.Series(tb[column]))
    return names


def text_values(series: pd.Series) -> set[str]:
    if isinstance(series.dtype, pd.CategoricalDtype):
        return {str(v) for v in series.cat.categories}
    if series.dtype == object or pd.api.types.is_string_dtype(series):
        return {str(v) for v in series.dropna().unique()}
    return set()


def old_version_state(run: dict) -> tuple[dict | None, list | None, set[str] | None]:
    """Load previous mappings from the checkout or Git, and entities from the built garden dataset."""
    namespace, old, short_name = run["namespace"], run.get("old_version"), run["short_name"]
    if not old:
        return None, None, None
    step = ROOT / f"etl/steps/data/garden/{namespace}/{old}/{short_name}"
    mapping_data = previous_file(run, step.with_suffix(".countries.json"))
    excluded_data = previous_file(run, step.with_suffix(".excluded_countries.json"))
    mapping = json.loads(mapping_data) if mapping_data is not None else None
    excluded = json.loads(excluded_data) if excluded_data is not None else None
    # A step without an exclusions file had none: only a step that is gone tells nothing.
    if excluded is None and mapping is not None:
        excluded = []
    return mapping, excluded, entities_of(namespace, old, short_name)


def carried_over(audit: dict, old_mapping: dict | None, old_excluded: list | None, old_entities: set | None) -> dict:
    """Move out of `audit` the findings the old version already had, and return them by section, with under
    `unknown` the sections that couldn't be split because the previous inputs are unavailable."""
    known = {
        "targets_not_canonical": None if old_mapping is None else set(old_mapping.values()),
        "excluded_canonical": None if old_excluded is None else set(old_excluded),
        "output_not_canonical": old_entities,
    }
    reasons = {
        "targets_not_canonical": "the old version's .countries.json is gone",
        "excluded_canonical": "the old version's step files are gone",
        "output_not_canonical": "the old garden dataset isn't built (`compare garden --rebuild-old` builds it)",
    }
    carried: dict = {"unknown": []}
    for key, old in known.items():
        if old is None:
            if audit[key]:
                carried["unknown"].append(f"{dict(SECTIONS)[key]}: {reasons[key]}, so every entry counts as new")
            continue
        name = lambda item: item["target"] if isinstance(item, dict) else item  # noqa: E731
        carried[key] = [item for item in audit[key] if name(item) in old]
        audit[key] = [item for item in audit[key] if name(item) not in old]
    if old_mapping is not None:
        # A new source name pointed at a target accepted earlier: worth a line, not a stop.
        carried["new_sources"] = sorted(
            f"`{source}` -> `{item['target']}`"
            for item in carried.get("targets_not_canonical", [])
            for source in item["sources"]
            if source not in old_mapping
        )
    return carried


def log_warnings(text: str) -> dict[str, list[str]]:
    """The entities listed under each harmonization warning (`* <entity>` lines after the message)."""
    found: dict[str, list[str]] = {}
    lines = text.splitlines()
    for i, line in enumerate(lines):
        for key, pattern in WARNINGS.items():
            if pattern.search(line):
                entities = []
                for following in lines[i + 1 :]:
                    item = following.strip()
                    if not item.startswith("* "):
                        break
                    entities.append(item[2:].strip())
                found.setdefault(key, [])
                found[key] += [e for e in entities if e not in found[key]]
    return found


def canonical_names() -> tuple[set[str], set[str], list[str]]:
    """Canonical entity names: the latest built regions dataset and the latest World Bank income groups."""
    from owid.catalog import Dataset

    notes = []
    regions_dirs = sorted((ROOT / "data/garden/regions").glob("*/regions"))
    if not regions_dirs:
        sys.exit(
            "No data/garden/regions/<version>/regions is built: build it (etlr data://garden/regions/<latest>/regions)."
        )
    tb = Dataset(regions_dirs[-1]).read("regions")
    canonical = set(tb["name"].dropna().astype(str))
    aggregates = set(tb[tb["region_type"].isin(["continent", "aggregate"])]["name"].dropna().astype(str))
    income_dirs = sorted((ROOT / "data/garden/wb").glob("*/income_groups"))
    if income_dirs:
        canonical |= set(Dataset(income_dirs[-1]).read("income_groups_latest")["classification"].dropna().astype(str))
    else:
        notes.append("no income_groups dataset is built, so the four income-group aggregates may show as non-canonical")
    return canonical, aggregates, notes


def targets_not_canonical(mapping: dict[str, str], canonical: set[str]) -> list[dict]:
    by_target: dict[str, list[str]] = {}
    for source, target in mapping.items():
        if target and target not in canonical:
            by_target.setdefault(target, []).append(source)
    return [{"target": t, "sources": sorted(s)} for t, s in sorted(by_target.items())]


def garden_entities(run: dict) -> set[str]:
    entities = entities_of(run["namespace"], run["new_version"], run["short_name"])
    if entities is None:
        sys.exit(
            f"data/garden/{run['namespace']}/{run['new_version']}/{run['short_name']} isn't built: run the garden step first."
        )
    return entities


def entities_of(namespace: str, version: str, short_name: str) -> set[str] | None:
    """The `country` values of a built garden dataset's tables, or None when it isn't built."""
    from owid.catalog import Dataset

    path = ROOT / f"data/garden/{namespace}/{version}/{short_name}"
    if not (path / "index.json").exists():
        return None
    ds = Dataset(path)
    entities: set[str] = set()
    for name in ds.table_names:
        tb = ds.read(name, reset_index=True, safe_types=False)
        if "country" in tb.columns:
            entities |= set(tb["country"].dropna().astype(str).unique())
    return entities


def render_audit(
    audit: dict,
    notes: list[str],
    not_checked: dict[str, str] | None = None,
    carried: dict | None = None,
    old_version: str | None = None,
) -> str:
    """The audit: the verdict, then every finding that is new in this version, then what wasn't checked, and last
    (under `CARRIED`) the findings the old version already had, which don't count for the verdict."""
    not_checked, carried = not_checked or {}, carried or {}
    labels = dict(SECTIONS)
    lines = ["# Harmonization audit (5c)", ""]
    stops = [label for key, label in SECTIONS if audit[key] and key in STOP]
    lines.append(
        "**Verdict:** " + (f"stop and decide with the user ({'; '.join(stops)})." if stops else "nothing blocks.")
    )
    kept = {key: items for key, items in carried.items() if key in labels and items}
    if kept:
        counts = "; ".join(f"{len(items)} {labels[key][0].lower()}{labels[key][1:]}" for key, items in kept.items())
        lines.append(
            f"Already in {old_version} and accepted then, so not counted above: {counts}. They are listed at the end "
            "of harmonization_audit.md."
        )
    for key, label in SECTIONS:
        items = audit[key]
        if not items:
            continue
        new = " new in this version" if key in carried else ""
        lines += ["", f"## {label}{new} ({len(items)})", ""]
        if key in not_checked:
            lines += [f"{not_checked[key][0].upper()}{not_checked[key][1:]}.", ""]
        lines += [item_line(item) for item in items]
    empty = {key: why for key, why in not_checked.items() if not audit[key]}
    unchecked = [f"- {labels[key]}: {why}." for key, why in empty.items() if not why.startswith(COMPUTED)]
    unchecked += [f"- {why}." for why in carried.get("unknown", [])]
    if unchecked:
        lines += ["", "## Not checked", ""] + unchecked
    notes = list(notes)
    notes += [f"{labels[key]}: none ({why})" for key, why in empty.items() if why.startswith(COMPUTED)]
    if carried.get("new_sources"):
        notes.append("new source names mapped to targets accepted earlier: " + ", ".join(carried["new_sources"]))
    if notes:
        lines += ["", "## Notes", ""] + [f"- {n}" for n in notes]
    if kept:
        lines += ["", f"{CARRIED} {old_version} (accepted in earlier updates)"]
        for key, items in kept.items():
            lines += ["", f"### {labels[key]} ({len(items)})", ""] + [item_line(item) for item in items]
    return "\n".join(lines)


def item_line(item) -> str:
    if isinstance(item, dict):
        return f"- `{item['target']}` <- {', '.join(f'`{s}`' for s in item['sources'])}"
    return f"- `{item}`"


# 5d


def regions(run: dict, args) -> int:
    namespace = need(run, "namespace")[0]
    sets = provider_sets(REGIONS_YML.read_text(), namespace)
    if not sets:
        print(f"No set in regions.yml is defined by `{namespace}` or a set named after it: 5d doesn't apply.")
        return 0
    print(f"Sets in regions.yml that `{namespace}` may define (check each against the new version, 5d):")
    for name, info in sets.items():
        print(f"- {name}: {info['regions']} region(s)")
        for note in info["notes"][:3]:
            print(f"  - {note}")
    return 0


def defined_by_producer(name: str, namespace: str) -> bool:
    return name == namespace or name.split("_")[0] == namespace or name.startswith(f"{namespace}_")


def provider_sets(text: str, namespace: str) -> dict[str, dict]:
    """`defined_by` values that name the producer (`oecd` -> `oecd_members`, `oecd_dac`), with the comments above
    their first region, which name the reference page and what to re-check."""
    sets: dict[str, dict] = {}
    lines = text.splitlines()
    for i, line in enumerate(lines):
        m = re.match(r"\s*defined_by:\s*(\S+)", line)
        if not m:
            continue
        name = m.group(1).strip("'\"")
        if not defined_by_producer(name, namespace):
            continue
        info = sets.setdefault(name, {"regions": 0, "notes": []})
        info["regions"] += 1
        if info["regions"] == 1:
            start = i
            while start > 0 and not lines[start].startswith("- "):
                start -= 1
            j = start - 1
            comments = []
            while j >= 0 and lines[j].lstrip().startswith("#"):
                comments.insert(0, lines[j].strip("# ").strip())
                j -= 1
            info["notes"] = [c for c in comments if c]
    return sets


# 5b-bis


def no_group_defined(namespace: str, regions_list: list[dict], entities: set[str]) -> str:
    """What to say when regions.yml has no group under the producer's name: the groups of it that the data has may still
    be the producer's own, under another name (`fao_2` for the `faostat` namespace)."""
    found = sorted(r["name"] for r in regions_list if r.get("members") and r.get("name") in entities)
    if not found:
        return f"N/A: `{namespace}` defines no group in regions.yml, and none of regions.yml's groups is in the data."
    return (
        f"NOT CHECKED: `{namespace}` defines no group in regions.yml under its own name, but the data has these groups: "
        + ", ".join(found)
        + '. Compare those the producer calculated, not the ones this step adds, with `--group "<name>"` (repeatable).'
    )


def groups(run: dict, args) -> int:
    import group_totals
    import yaml
    from owid.catalog import Dataset

    namespace, new, short_name = need(run, "namespace", "new_version", "short_name")
    regions_list = yaml.safe_load(REGIONS_YML.read_text())
    try:
        wanted = group_totals.groups_of(regions_list, lambda name: defined_by_producer(name, namespace), args.group)
    except ValueError as e:
        sys.exit(f"{e}. Give the name as regions.yml writes it.")
    path = ROOT / f"data/garden/{namespace}/{new}/{short_name}"
    if not (path / "index.json").exists():
        sys.exit(f"No built garden dataset at {path.relative_to(ROOT)}: run the step first.")
    ds = Dataset(path)
    if not wanted:
        print(no_group_defined(namespace, regions_list, garden_entities(run)))
        return 0
    results, unread = {}, []
    for name in ds.table_names:
        tb = ds.read(name, reset_index=False, safe_types=False)
        dims = [str(n) for n in tb.index.names if n]
        result = group_totals.compare(pd.DataFrame(tb).reset_index(), wanted, dims)
        if result is None:
            unread.append(name)
        else:
            results[name] = result
    found = {g for r in results.values() for g in r.groups}
    text = group_totals.render(results, [g for g in wanted if g not in found])
    if unread:
        text += f"\nTables without an entity and a time column, not compared: {', '.join(unread)}.\n"
    out = workbench(short_name) / "group_totals.md"
    out.write_text(text)
    print(shorten(text.split("\n## Not compared")[0], out))
    print(f"Full list: {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
