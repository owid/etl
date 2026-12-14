"""Stage `preflight` (steps 6b and 6c, items [6b], [6c]): the mechanical metadata checks, in one call.

    update_step.py preflight <short_name> [--no-links]

It checks, and writes to `workbench/<short_name>/preflight.md`:
- the new `.dvc` files against their old twins, since `etl update` copies them verbatim but for `date_accessed`:
  `date_published` unchanged, the year in `citation_full` / `attribution` different from `date_published`'s, and the
  license (still to confirm against the producer's terms page);
- the mandatory fields of every indicator in the built grapher dataset (6c's table), `description_processing` on
  every `major` indicator, and `update_period_days` in the garden `.meta.yml`;
- every URL in the new `.dvc` and `.meta.yml` files: its HTTP status, and for a URL with a fragment whether the page
  body has that anchor (non-DOM fragments skipped). A failure gets a Wayback availability lookup with its capture
  date, as evidence for the user; no check here clears or condemns a link, a real browser does;
- prose numbers carried over: sentences with numbers that are identical in the old version's metadata (country
  counts, year ranges), next to the new data's actual entity count and year range;
- codespell on the new files.

Left to judgment: the producer's real release date and terms, typos and style (`/check-metadata-typos`,
`/check-metadata-style`), clarity, the contrast with the producer's documentation (6b-docs), the changelog, links in
chart configs, and every fix to reader-facing text, which the user agrees first (reference/metadata.md).
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests
import yaml
from run_state import ROOT, need, read_run, workbench

URL = re.compile(r"https?://[^\s\"'<>`]+")
# Characters a URL picks up from the text around it: closing parens of markdown links, sentence punctuation.
TRAILING = ".,;:)>]}*"
# Fragments that name no element id: scroll-to-text, query-like (#gid=, #page=), hash routes, hashbangs.
NON_DOM = re.compile(r"[=/]|^!")
HEADERS = {"User-Agent": "Mozilla/5.0"}
TIMEOUT = 20
# Fields every indicator needs (reference/metadata.md, 6c), as attribute paths on VariableMeta.
MANDATORY = [
    "title",
    "unit",
    "short_unit",
    "description_short",
    "description_key",
    "processing_level",
    "presentation.topic_tags",
    "presentation.attribution_short",
    "display.numDecimalPlaces",
    "display.tolerance",
    "display.name",
]
NUMBER_SENTENCE = re.compile(
    r"[^.\n]*\b(?:1[89]\d\d|20\d\d|\d+\s+(?:countries|economies|territories|regions|categories))\b[^.\n]*"
)


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="update_step.py preflight", description=__doc__)
    parser.add_argument("short_name")
    parser.add_argument("--no-links", action="store_true", help="skip the link and anchor checks")
    args = parser.parse_args(argv)

    run = read_run(args.short_name)
    namespace, old, new, short_name = need(run, "namespace", "old_version", "new_version", "short_name")
    files = metadata_files(namespace, new)
    sections = [
        dvc_freshness(namespace, old, new),
        coverage(namespace, new, short_name),
        carried_numbers(namespace, old, new, short_name),
        codespell(files),
    ]
    if not args.no_links:
        sections.append(links(files))
    report = "\n\n".join(s for s in sections if s)
    path = workbench(short_name) / "preflight.md"
    path.write_text("# Preflight\n\n" + report + "\n")
    print(report)
    print(f"\nWritten to {path}. Left to judgment: reference/metadata.md (6b, 6c).")
    return 0


def metadata_files(namespace: str, version: str) -> list[Path]:
    folders = [ROOT / f"snapshots/{namespace}/{version}"] + [
        ROOT / f"etl/steps/data/{c}/{namespace}/{version}" for c in ("meadow", "garden", "grapher")
    ]
    return sorted(p for f in folders if f.exists() for p in f.rglob("*") if p.name.endswith((".dvc", ".meta.yml")))


# .dvc freshness


def dvc_freshness(namespace: str, old: str, new: str) -> str:
    lines = ["## Snapshot .dvc against the old version"]
    for path in sorted((ROOT / f"snapshots/{namespace}/{new}").glob("*.dvc")):
        twin = ROOT / f"snapshots/{namespace}/{old}/{path.name}"
        lines += [f"- `{path.name}`"] + [
            f"  - {f}" for f in dvc_findings(load_origin(path), load_origin(twin) if twin.exists() else None)
        ]
    return "\n".join(lines) if len(lines) > 1 else ""


def load_origin(path: Path) -> dict:
    meta = (yaml.safe_load(path.read_text()) or {}).get("meta") or {}
    return meta.get("origin") or {}


def dvc_findings(new: dict, old: dict | None) -> list[str]:
    found = []
    published, accessed = str(new.get("date_published") or ""), str(new.get("date_accessed") or "")
    if old is not None and published and published == str(old.get("date_published") or ""):
        found.append(f"`date_published` is unchanged ({published}): set the producer's release date for this version")
    if published and published == accessed:
        found.append("`date_published` equals `date_accessed`: fine only when no release date can be found")
    year = published[:4]
    for field in ("citation_full", "attribution"):
        years = re.findall(r"\b(?:19|20)\d\d\b", str(new.get(field) or ""))
        if year and years and year not in years:
            found.append(
                f"`{field}` names {', '.join(sorted(set(years)))}, not {year}: stale, or an edition year (note it)"
            )
    if old is not None and new.get("license") == old.get("license"):
        license_ = new.get("license") or {}
        found.append(
            f"license copied as is ({license_.get('name')}): confirm it against {license_.get('url') or 'the terms page'}"
        )
    return found or ["nothing to check"]


# Coverage


def coverage(namespace: str, new: str, short_name: str) -> str:
    from owid.catalog import Dataset

    lines = ["## Mandatory metadata fields"]
    meta_yml = ROOT / f"etl/steps/data/garden/{namespace}/{new}/{short_name}.meta.yml"
    if meta_yml.exists():
        dataset = (yaml.safe_load(meta_yml.read_text()) or {}).get("dataset") or {}
        if "update_period_days" not in dataset:
            lines.append(f"- `dataset.update_period_days` is missing from {meta_yml.relative_to(ROOT)}")
    path = ROOT / f"data/grapher/{namespace}/{new}/{short_name}"
    if not (path / "index.json").exists():
        lines.append(f"- {path.relative_to(ROOT)} isn't built: run the grapher step, then this again.")
        return "\n".join(lines)
    ds = Dataset(path)
    missing: dict[str, list[str]] = {}
    for table in ds.table_names:
        tb = ds.read(table, reset_index=False, load_data=False)
        for column in tb.columns:
            for problem in indicator_problems(tb[column].metadata):
                missing.setdefault(problem, []).append(f"{table}.{column}")
    if not missing:
        lines.append("- Every indicator has every mandatory field.")
    for problem, columns in sorted(missing.items()):
        shown = ", ".join(f"`{c}`" for c in columns[:8]) + (f" (+{len(columns) - 8})" if len(columns) > 8 else "")
        lines.append(f"- {problem} ({len(columns)}): {shown}")
    return "\n".join(lines)


def indicator_problems(meta) -> list[str]:
    problems = []
    for field in MANDATORY:
        value = meta
        for part in field.split("."):
            value = getattr(value, part, None) if not isinstance(value, dict) else value.get(part)
        if value is None or (isinstance(value, (list, str)) and not value and field not in ("unit", "short_unit")):
            problems.append(f"missing `{field}`")
    if getattr(meta, "processing_level", None) == "major" and not getattr(meta, "description_processing", None):
        problems.append("`processing_level: major` without `description_processing`")
    return problems


# Carried-over numbers


def carried_numbers(namespace: str, old: str, new: str, short_name: str) -> str:
    """Sentences with numbers that read exactly as in the old version: the counts and ranges a revision may have
    made wrong."""
    old_text = "\n".join(p.read_text() for p in metadata_files(namespace, old))
    carried = []
    for path in metadata_files(namespace, new):
        for sentence in NUMBER_SENTENCE.findall(path.read_text()):
            sentence = " ".join(sentence.split())
            if len(sentence) > 20 and sentence in " ".join(old_text.split()):
                carried.append((path.name, sentence))
    if not carried:
        return ""
    lines = ["## Numbers in prose carried over from the old version (check each against the new data)"]
    by_sentence: dict[str, list[str]] = {}
    for name, sentence in carried:
        by_sentence.setdefault(sentence, []).append(name)
    for sentence, names in by_sentence.items():
        where = f"`{names[0]}`" + (f" and {len(names) - 1} more" if len(names) > 1 else "")
        lines.append(f"- {where}: {sentence[:300]}")
    lines.append(data_extent(namespace, new, short_name))
    return "\n".join(lines)


def data_extent(namespace: str, version: str, short_name: str) -> str:
    from owid.catalog import Dataset

    path = ROOT / f"data/garden/{namespace}/{version}/{short_name}"
    if not (path / "index.json").exists():
        return "- (The garden dataset isn't built, so its extent isn't shown.)"
    ds = Dataset(path)
    parts = []
    for table in ds.table_names:
        tb = ds.read(table, reset_index=True, safe_types=False)
        entity = next((c for c in ("country", "entity") if c in tb.columns), None)
        time = next((c for c in ("year", "date") if c in tb.columns), None)
        if entity and time:
            parts.append(f"`{table}`: {tb[entity].nunique()} entities, {tb[time].min()} to {tb[time].max()}")
    return "- The new data: " + "; ".join(parts) if parts else ""


# codespell


def codespell(files: list[Path]) -> str:
    binary = ROOT / ".venv/bin/codespell"
    if not files or not binary.exists():
        return ""
    result = subprocess.run([str(binary), *map(str, files)], capture_output=True, text=True, cwd=ROOT)
    hits = [line.replace(str(ROOT) + "/", "") for line in result.stdout.splitlines() if line.strip()]
    if not hits:
        return "## codespell\n- No typo found (style and clarity still need /check-metadata-style)."
    return "## codespell\n" + "\n".join(f"- {h}" for h in hits)


# Links


def urls_in(files: list[Path]) -> list[str]:
    found = []
    for path in files:
        # Comment lines carry template boilerplate (the metadata reference link), not reader-facing links.
        text = "\n".join(line for line in path.read_text().splitlines() if not line.lstrip().startswith("#"))
        for url in URL.findall(text):
            found.append(clean_url(url))
    return sorted(set(found))


def clean_url(url: str) -> str:
    """Drop what the text around a URL glued to it: sentence punctuation, and a closing paren that has no opening
    one in the URL (a markdown link), while keeping balanced ones (`.../a_(b)`)."""
    while url and url[-1] in TRAILING:
        if url[-1] == ")" and url.count("(") >= url.count(")"):
            break
        url = url[:-1]
    return url


def links(files: list[Path]) -> str:
    lines = ["## Links in the new .dvc and .meta.yml files"]
    problems = []
    urls = urls_in(files)

    def check(url: str) -> tuple[str, int | str, str | None]:
        page, _, fragment = url.partition("#")
        return (url, *fetch(page, want_body=bool(fragment) and not NON_DOM.search(fragment)))

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(check, urls))
    for url, status, body in results:
        page, _, fragment = url.partition("#")
        if not (isinstance(status, int) and status < 400):
            problems.append(
                f"- {status} `{url}` ({wayback(page)}): signal, not proof; check with WebFetch or a browser"
            )
        elif body is not None and not has_anchor(body, fragment):
            problems.append(
                f"- NO-ANCHOR `{url}`: the page has no element with that id in its HTML (may render client-side)"
            )
    lines.append(f"- {len(urls)} URLs checked, {len(problems)} to look at.")
    return "\n".join(lines + problems)


def fetch(url: str, want_body: bool) -> tuple[int | str, str | None]:
    session = owid_session() if "ourworldindata.org" in url else requests
    # OWID hosts keep the shared session's `owid-etl/...` User-Agent (CLAUDE.md); others get a browser-like one.
    headers = None if "ourworldindata.org" in url else HEADERS
    try:
        if not want_body:
            response = session.head(url, headers=headers, timeout=TIMEOUT, allow_redirects=True)
            if response.status_code in (403, 405) or response.status_code >= 500:
                response = session.get(url, headers=headers, timeout=TIMEOUT, allow_redirects=True, stream=True)
            return response.status_code, None
        response = session.get(url, headers=headers, timeout=TIMEOUT, allow_redirects=True)
        return response.status_code, response.text
    except requests.RequestException as e:
        if want_body:
            return type(e).__name__, None
        try:  # Some servers loop or fail on HEAD alone.
            return session.get(
                url, headers=headers, timeout=TIMEOUT, allow_redirects=True, stream=True
            ).status_code, None
        except requests.RequestException:
            return type(e).__name__, None


def owid_session():
    from etl.http import session

    return session


def has_anchor(body: str, fragment: str) -> bool:
    return any(f"{attr}={q}{fragment}{q}" in body for attr in ("id", "name") for q in ('"', "'"))


def wayback(url: str) -> str:
    """The closest Wayback capture, with its date: evidence for the user, never a verdict (a missing capture proves
    nothing, an old one says nothing about today)."""
    try:
        response = requests.get("https://archive.org/wayback/available", params={"url": url}, timeout=TIMEOUT)
        closest = (response.json().get("archived_snapshots") or {}).get("closest") or {}
    except (requests.RequestException, ValueError):
        return "Wayback lookup failed"
    if not closest:
        return "no Wayback capture, which proves nothing"
    stamp = closest.get("timestamp", "")
    return f"Wayback capture of {stamp[:4]}-{stamp[4:6]}-{stamp[6:8]}"


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
