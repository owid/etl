"""Stage `checks` (steps 5b, 5c, 5d): what the step's own checks say, and the country harmonization audit.

    update_step.py checks <short_name> sanity          # 5b: logs of the sanity checks 1d catalogued
    update_step.py checks <short_name> harmonization   # 5c: the six-section audit, with its verdict
    update_step.py checks <short_name> regions         # 5d: the producer's sets in regions.yml

`sanity` turns on each log-control flag the 1d catalog found in the new garden step, re-runs the step (`etlr --force
--only`), turns the flags off again (always, even when the run fails) and lists the log lines that report findings:
warnings, drops, outliers, failed assertions. A green run isn't proof the invariants held: checks that log instead of
raising pass silently. Output: `sanity_checks.log` and `sanity_checks.md`.

`harmonization` re-runs the garden step into `harmonization.log`, reads its three harmonization warnings (missing
and unused mappings, unknown excluded entries), validates every `.countries.json` target and every entity in the built
garden tables against the canonical set (the latest regions dataset plus the latest World Bank income groups), flags
"(Provider)"-suffixed targets as provider regions not yet in `regions.yml` (`/add-provider-regions`), and audits
`.excluded_countries.json` (canonical entries dropped; an empty file to delete, and whether the step loads it by
explicit path, which then fails). It writes `harmonization_audit.md`, listing every flagged entity, and says whether
to stop and decide with the user.

`regions` lists the sets in `regions.yml` that this dataset's producer defines (membership sets included), with the
reference page and `# NOTE:` of each, for the drift check.

Left to judgment: what each sanity finding means, the triage of each flagged entity (typo, alias, custom aggregate),
and whether a provider's regions drifted (reference/sanity-checks.md, reference/harmonization.md).
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

from run_state import ROOT, need, read_run, step_uri, workbench

WARNINGS = {
    "missing": re.compile(r"\d+ missing values in mapping\."),
    "unused": re.compile(r"\d+ unused values in mapping\."),
    "unknown_excluded": re.compile(r"Unknown country names in excluded countries file:"),
}
FINDING = re.compile(r"warning|dropped|outlier|assertionerror|sanity", re.I)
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
    parser.add_argument("what", choices=["sanity", "harmonization", "regions"])
    parser.add_argument("--no-rerun", action="store_true", help="harmonization: read the existing harmonization.log")
    args = parser.parse_args(argv)
    run = read_run(args.short_name)
    return {"sanity": sanity, "harmonization": harmonization, "regions": regions}[args.what](run, args)


def garden_step(run: dict) -> Path:
    namespace, new, short_name = need(run, "namespace", "new_version", "short_name")
    return ROOT / f"etl/steps/data/garden/{namespace}/{new}/{short_name}"


def run_garden(run: dict, log: Path) -> int:
    uri = step_uri(run, "garden")  # a private dataset's step is data-private://
    result = subprocess.run(
        [str(ROOT / ".venv/bin/etlr"), uri, "--force", "--only"], capture_output=True, text=True, cwd=ROOT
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
    lines.append(f"- Lines reporting findings ({len(findings)}):")
    lines += [f"  - {line.strip()[:300]}" for line in findings[:60]]
    if len(findings) > 60:
        lines.append(f"  - ... {len(findings) - 60} more in {log.name}")
    (folder / "sanity_checks.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))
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
    if excluded_file.exists():
        excluded = json.loads(excluded_file.read_text())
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
    provider = [t["target"] for t in audit["targets_not_canonical"] if PROVIDER_SUFFIX.search(t["target"])]
    if provider:
        notes.append(
            "targets that look like a provider's regions not yet in regions.yml (judge each by name; for a provider's "
            f"regions, offer /add-provider-regions): {', '.join(provider)}"
        )
    in_aggregates = sorted(set(audit["excluded_canonical"]) & aggregates)
    if in_aggregates:
        notes.append(f"excluded entries that are continents or aggregates: {', '.join(in_aggregates)}")

    report = render_audit(audit, notes)
    (folder / "harmonization_audit.md").write_text(report + "\n")
    print(report)
    print(f"\nWritten to {folder / 'harmonization_audit.md'}. Triage: reference/harmonization.md (5c).")
    return 0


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
    from owid.catalog import Dataset

    path = ROOT / f"data/garden/{run['namespace']}/{run['new_version']}/{run['short_name']}"
    if not (path / "index.json").exists():
        sys.exit(f"{path.relative_to(ROOT)} isn't built: run the garden step first.")
    ds = Dataset(path)
    entities: set[str] = set()
    for name in ds.table_names:
        tb = ds.read(name, reset_index=True, safe_types=False)
        if "country" in tb.columns:
            entities |= set(tb["country"].dropna().astype(str).unique())
    return entities


def render_audit(audit: dict, notes: list[str]) -> str:
    lines = ["# Harmonization audit (5c)", ""]
    stops = [label for key, label in SECTIONS if audit[key] and key in STOP]
    lines.append(
        "**Verdict:** " + (f"stop and decide with the user ({'; '.join(stops)})." if stops else "nothing blocks.")
    )
    for key, label in SECTIONS:
        items = audit[key]
        if not items:
            continue
        lines += ["", f"## {label} ({len(items)})", ""]
        for item in items:
            if isinstance(item, dict):
                lines.append(f"- `{item['target']}` <- {', '.join(f'`{s}`' for s in item['sources'])}")
            else:
                lines.append(f"- `{item}`")
    if notes:
        lines += ["", "## Notes", ""] + [f"- {n}" for n in notes]
    return "\n".join(lines)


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
        if not (name == namespace or name.startswith(f"{namespace}_") or name.split("_")[0] == namespace):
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


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
