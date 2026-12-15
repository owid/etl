"""Stage `preflight` (steps 6b and 6c, items [6b], [6c]): the mechanical metadata checks, in one call.

    update_step.py preflight <short_name> [--no-links]

It checks the run's own files (a version folder can hold other datasets updated the same day), and writes to
`workbench/<short_name>/preflight.md`:
- the new `.dvc` files against their old twins, since `etl update` copies them verbatim but for `date_accessed`:
  `date_published` unchanged (expected when the file is byte-identical to the old one), the year in `citation_full` /
  `attribution` different from `date_published`'s, and the license (still to confirm against the producer's terms
  page);
- the mandatory fields of every indicator in the built grapher dataset (6c's table), `description_processing` on
  every `major` indicator, and `update_period_days` in the garden `.meta.yml`;
- every URL in the new `.dvc` and `.meta.yml` files: its HTTP status, and for a URL with a fragment whether the page
  body has that anchor (non-DOM fragments skipped); a permanent redirect (301, 308) with its target, so the URL gets
  updated. A failure gets a Wayback availability lookup with its capture date, as evidence for the user; no check
  here clears or condemns a link, a real browser does;
- prose numbers carried over: sentences of the prose fields (descriptions, notes, subtitles, `description_key`) with
  a number that read exactly as in the old version (counts, ranges, sample sizes, years), next to the new data's
  actual entity count and year range;
- the published charts on the old version's indicators, with the whole text and the time bounds of their own config
  (title, subtitle, note, `minTime`/`maxTime`), for the contrast with the producer's documentation (6b-docs) and as an
  early look at pins that would hide the new data (step 7's hardcoded-years audit grades them); a price base year in
  that text ("constant 2023 US$") that the new version of the chart's indicators doesn't have; and how many draft
  charts it left out.

Left to judgment: the producer's real release date and terms, typos and style (`/check-metadata-typos`,
`/check-metadata-style`), clarity, the contrast with the producer's documentation (6b-docs), the changelog, links in
chart configs, and every fix to reader-facing text, which the user agrees first (reference/metadata.md).
"""

from __future__ import annotations

import argparse
import re
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests
import yaml
from run_state import ROOT, need, read_run, workbench
from stage_compare import time_range

URL = re.compile(r"https?://[^\s\"'<>`]+")
# Characters a URL picks up from the text around it: closing parens of markdown links, sentence punctuation, and
# the markers of emphasis around a link (`_[text](url)_`, `**[text](url)**`).
TRAILING = ".,;:)>]}*"
EMPHASIS = "_*"
# A price base year in reader-facing text: "constant 2023 US$", "in 2021 international-$", "2017 prices".
PRICE_BASE = re.compile(
    r"\b(?:constant|in|at)\s+((?:19|20)\d\d)\s+(?:US\$|US dollars|international[- ]\$|int\.?-?\$|dollars|euros|prices|PPPs?)"
    r"|\b((?:19|20)\d\d)\s+(?:prices|PPPs?|US\$|international[- ]\$)",
    re.I,
)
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
# Reader-facing prose in a `.dvc` or `.meta.yml`: the fields whose numbers (counts, ranges, sample sizes, years) a new
# release can make wrong. Field values such as `date_published` are checked elsewhere.
PROSE_KEYS = {
    "description", "description_snapshot", "description_short", "description_key", "description_processing",
    "description_from_producer", "note", "subtitle",
}  # fmt: skip
NUMBER = re.compile(r"\d{2,}")
SENTENCE_END = re.compile(r"(?<=[.!?])\s+")
PERMANENT = (301, 308)


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="update_step.py preflight", description=__doc__)
    parser.add_argument("short_name")
    parser.add_argument("--no-links", action="store_true", help="skip the link and anchor checks")
    args = parser.parse_args(argv)

    run = read_run(args.short_name)
    namespace, old, new, short_name = need(run, "namespace", "old_version", "new_version", "short_name")
    names = own_names(run)
    files = metadata_files(namespace, new, names)
    sections = [
        dvc_freshness(namespace, old, new, names),
        coverage(namespace, new, short_name),
        carried_numbers(namespace, old, new, short_name, names),
    ]
    if not args.no_links:
        sections.append(links(files))
    sections.append(chart_texts(run))
    report = "\n\n".join(s for s in sections if s)
    path = workbench(short_name) / "preflight.md"
    path.write_text("# Preflight\n\n" + report + "\n")
    print(report)
    print(f"\nWritten to {path}. Left to judgment: reference/metadata.md (6b, 6c).")
    return 0


def own_names(run: dict) -> set[str]:
    """The file stems that belong to this run: its datasets' short names and its snapshots' names. A version folder
    can hold other datasets updated the same day."""
    names = set(run.get("group") or [run["short_name"]])
    return names | {uri.rsplit("/", 1)[-1].split(".")[0] for uri in run.get("snapshots", [])}


def metadata_files(namespace: str, version: str, names: set[str] | None = None) -> list[Path]:
    folders = [ROOT / f"snapshots/{namespace}/{version}"] + [
        ROOT / f"etl/steps/data/{c}/{namespace}/{version}" for c in ("meadow", "garden", "grapher")
    ]
    return sorted(
        p
        for f in folders
        if f.exists()
        for p in f.rglob("*")
        if p.name.endswith((".dvc", ".meta.yml")) and (names is None or p.name.split(".")[0] in names)
    )


# .dvc freshness


def dvc_freshness(namespace: str, old: str, new: str, names: set[str] | None = None) -> str:
    lines = ["## Snapshot .dvc against the old version"]
    for path in sorted((ROOT / f"snapshots/{namespace}/{new}").glob("*.dvc")):
        if names is not None and path.name.split(".")[0] not in names:
            continue
        twin = ROOT / f"snapshots/{namespace}/{old}/{path.name}"
        same_file = twin.exists() and load_md5(path) is not None and load_md5(path) == load_md5(twin)
        lines += [f"- `{path.name}`"] + [
            f"  - {f}" for f in dvc_findings(load_origin(path), load_origin(twin) if twin.exists() else None, same_file)
        ]
    return "\n".join(lines) if len(lines) > 1 else ""


def load_origin(path: Path) -> dict:
    meta = (yaml.safe_load(path.read_text()) or {}).get("meta") or {}
    return meta.get("origin") or {}


def load_md5(path: Path) -> str | None:
    outs = (yaml.safe_load(path.read_text()) or {}).get("outs") or []
    return outs[0].get("md5") if outs else None


def dvc_findings(new: dict, old: dict | None, same_file: bool = False) -> list[str]:
    """`same_file`: the new file is byte-identical to the old version's, so its release date is the old one."""
    found = []
    published, accessed = str(new.get("date_published") or ""), str(new.get("date_accessed") or "")
    if old is not None and published and published == str(old.get("date_published") or ""):
        found.append(
            f"`date_published` is unchanged ({published}), as it should be: the file is byte-identical to the old "
            "version's. Check the producer hasn't released on another channel (reference/snapshot.md)"
            if same_file
            else f"`date_published` is unchanged ({published}): set the producer's release date for this version"
        )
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


def carried_numbers(namespace: str, old: str, new: str, short_name: str, names: set[str] | None = None) -> str:
    """Sentences of reader-facing prose with numbers that read exactly as in the old version: the counts, ranges and
    sample sizes a new release may have made wrong."""
    old_sentences = {s for p in metadata_files(namespace, old, names) for s in number_sentences(p.read_text())}
    carried = []
    for path in metadata_files(namespace, new, names):
        for sentence in number_sentences(path.read_text()):
            if sentence in old_sentences:
                carried.append((path.name, sentence))
    if not carried:
        return ""
    lines = ["## Numbers in prose carried over from the old version (check each against the new data)"]
    by_sentence: dict[str, list[str]] = {}
    for name, sentence in carried:
        by_sentence.setdefault(sentence, []).append(name)
    for sentence, names in by_sentence.items():
        where = f"`{names[0]}`" + (f" and {len(names) - 1} more" if len(names) > 1 else "")
        lines.append(f"- {where}: {sentence}")
    lines.append(data_extent(namespace, new, short_name))
    return "\n".join(lines)


def number_sentences(text: str) -> list[str]:
    """The sentences with a number (two digits or more) in the prose fields of a `.dvc` or `.meta.yml`."""
    try:
        data = yaml.safe_load(text)
    except yaml.YAMLError:
        return []
    found = []
    for prose in prose_values(data):
        for sentence in SENTENCE_END.split(" ".join(prose.split())):
            if len(sentence) > 20 and NUMBER.search(sentence):
                found.append(sentence)
    return found


def prose_values(node, key: str | None = None):
    """String values under a prose key (and the items of a prose list), anywhere in the YAML."""
    if isinstance(node, dict):
        for k, v in node.items():
            yield from prose_values(v, k)
    elif isinstance(node, list):
        for item in node:
            yield from prose_values(item, key)
    elif isinstance(node, str) and key in PROSE_KEYS:
        yield node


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
            times = time_range(tb.dropna(subset=[time]).set_index(time), time)
            parts.append(f"`{table}`: {tb[entity].nunique()} entities, {' to '.join(times)}")
    return "- The new data: " + "; ".join(parts) if parts else ""


# Chart texts


def chart_texts(run: dict) -> str:
    """The published charts on the old version's indicators, with their own config's text and time bounds, from the
    branch's staging server (a copy of production's configs from when it was built)."""
    from run_state import staging_env

    query = (
        "SELECT DISTINCT c.id, cc.slug, c.published, JSON_UNQUOTE(JSON_EXTRACT(cc.config, '$.title')) title, "
        "JSON_UNQUOTE(JSON_EXTRACT(cc.config, '$.subtitle')) subtitle, JSON_UNQUOTE(JSON_EXTRACT(cc.config, '$.note')) note, "
        "JSON_EXTRACT(cc.config, '$.minTime') min_time, JSON_EXTRACT(cc.config, '$.maxTime') max_time "
        "FROM charts c JOIN chart_configs cc ON cc.id = c.configId JOIN chart_dimensions cd ON cd.chartId = c.id "
        "JOIN variables v ON v.id = cd.variableId "
        "WHERE v.catalogPath LIKE %(p)s ORDER BY c.id"
    )
    uses = (
        "SELECT DISTINCT cd.chartId chart_id, v.catalogPath path FROM chart_dimensions cd "
        "JOIN variables v ON v.id = cd.variableId WHERE v.catalogPath LIKE %(p)s"
    )
    escape = lambda s: s.replace("_", "\\_")  # noqa: E731
    path = f"grapher/{escape(run['namespace'])}/{escape(run['old_version'])}/{escape(run['short_name'])}/%"
    try:
        env = staging_env(run.get("branch") or "")
        charts = env.read_sql(query, params={"p": path})
        used = env.read_sql(uses, params={"p": path})
    except Exception as e:  # no staging server yet, or no access: 6b-docs reads production's configs by hand
        return (
            f"## Chart texts\n- Couldn't read the staging server's chart configs ({type(e).__name__}): read the same "
            "charts' production configs by hand (reference/metadata.md, links in chart configs)."
        )
    lines = ["## Chart texts and time bounds (published charts on the old version, from staging)"]
    # The indicators each chart reads, as `<table>#<column>`, and what the new version says of each.
    new_texts = indicator_texts(run["namespace"], run["new_version"], run["short_name"])
    reads: dict[int, list[str]] = {}
    for row in used.itertuples():
        reads.setdefault(int(row.chart_id), []).append(str(row.path).rsplit("/", 1)[-1])
    # A NULL reads back as NaN, which is truthy: make it None.
    charts = charts.astype(object).where(charts.notna(), None)
    drafts = [str(row.id) for row in charts.itertuples() if not row.published]
    for row in charts.itertuples():
        if not row.published:
            continue
        bounds = ", ".join(
            f"{k} {v}" for k, v in (("minTime", row.min_time), ("maxTime", row.max_time)) if v is not None
        )
        lines.append(
            f"- {row.id} `{row.slug}`: {row.title or '(title from the indicator)'}" + (f" [{bounds}]" if bounds else "")
        )
        for label, text in (("subtitle", row.subtitle), ("note", row.note)):
            if text:
                lines.append(f"  - {label}: {' '.join(str(text).split())}")
        text = " ".join(str(t) for t in (row.title, row.subtitle, row.note) if t)
        indicators = {key: new_texts[key] for key in reads.get(int(row.id), []) if key in new_texts}
        lines += [f"  - PRICE BASE: {finding}" for finding in price_base_findings(text, indicators)]
    if len(lines) == 1:
        lines.append("- No published chart on the old version's indicators.")
    else:
        lines.append("- On a day axis, minTime/maxTime count days from 2020-01-21.")
    if drafts:
        lines.append(f"- Not listed: {len(drafts)} draft chart(s) on the old version (ids {', '.join(drafts)}).")
    if not new_texts:
        lines.append("- Price base years weren't compared: the new grapher dataset isn't built.")
    return "\n".join(lines)


def indicator_texts(namespace: str, version: str, short_name: str) -> dict[str, str]:
    """{`<table>#<column>`: unit, short unit, title and description_short} of a built grapher dataset's indicators."""
    from owid.catalog import Dataset

    path = ROOT / f"data/grapher/{namespace}/{version}/{short_name}"
    if not (path / "index.json").exists():
        return {}
    ds = Dataset(path)
    texts = {}
    for table in ds.table_names:
        tb = ds.read(table, reset_index=False, load_data=False)
        for column in tb.columns:
            meta = tb[column].metadata
            fields = (meta.unit, meta.short_unit, meta.title, meta.description_short)
            texts[f"{table}#{column}"] = " | ".join(str(f) for f in fields if f)
    return texts


def price_base_years(text: str) -> set[str]:
    return {a or b for a, b in PRICE_BASE.findall(text or "")}


def price_base_findings(chart_text: str, indicators: dict[str, str]) -> list[str]:
    """A price base year the chart's own text names that one of its indicators doesn't have in the new version: the
    text was written for another base year (a chart's pinned text doesn't follow the indicator's metadata)."""
    said = price_base_years(chart_text)
    found = []
    for key, text in sorted(indicators.items()):
        base = price_base_years(text)
        stale = sorted(said - base)
        # A text that names the indicator's base year too is fine: the other year belongs to another indicator.
        if base and said and not said & base:
            found.append(
                f"the chart's text says {', '.join(stale)}; `{key}` is in {', '.join(sorted(base))} in the new version"
            )
    return found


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
    while url and url[-1] in TRAILING + EMPHASIS:
        if url[-1] == ")" and url.count("(") >= url.count(")"):
            break
        # An underscore or asterisk can end a real URL: it is markup only when a markdown link closes before it.
        if url[-1] in EMPHASIS and not (url.rstrip(EMPHASIS).endswith(")") and url.count("(") < url.count(")")):
            break
        url = url[:-1]
    return url


def links(files: list[Path]) -> str:
    lines = ["## Links in the new .dvc and .meta.yml files"]
    problems = []
    urls = urls_in(files)

    def check(url: str) -> tuple[str, int | str, str | None, str | None]:
        page, _, fragment = url.partition("#")
        return (url, *fetch(page, want_body=bool(fragment) and not NON_DOM.search(fragment)))

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(check, urls))
    for url, status, body, moved in results:
        page, _, fragment = url.partition("#")
        if moved:
            problems.append(f"- MOVED `{url}` permanently to `{moved}`: update the URL (and check it's the same page)")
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


def fetch(url: str, want_body: bool) -> tuple[int | str, str | None, str | None]:
    """The final status, the body when asked, and where a permanent redirect (301, 308) on the way ended up."""
    session = owid_session() if "ourworldindata.org" in url else requests
    # OWID hosts keep the shared session's `owid-etl/...` User-Agent (CLAUDE.md); others get a browser-like one.
    headers = None if "ourworldindata.org" in url else HEADERS
    try:
        if not want_body:
            response = session.head(url, headers=headers, timeout=TIMEOUT, allow_redirects=True)
            if response.status_code in (403, 405) or response.status_code >= 500:
                response = session.get(url, headers=headers, timeout=TIMEOUT, allow_redirects=True, stream=True)
            return response.status_code, None, moved_to(response)
        response = session.get(url, headers=headers, timeout=TIMEOUT, allow_redirects=True)
        return response.status_code, response.text, moved_to(response)
    except requests.RequestException as e:
        if want_body:
            return type(e).__name__, None, None
        try:  # Some servers loop or fail on HEAD alone.
            response = session.get(url, headers=headers, timeout=TIMEOUT, allow_redirects=True, stream=True)
            return response.status_code, None, moved_to(response)
        except requests.RequestException:
            return type(e).__name__, None, None


def moved_to(response) -> str | None:
    history = getattr(response, "history", None) or []
    if any(getattr(r, "status_code", None) in PERMANENT for r in history):
        return getattr(response, "url", None)
    return None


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
