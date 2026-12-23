"""Build the Google Docs suggestions that swap a doc's explorer or chart links for their multidim links.

Reads a doc as `documents.get` JSON (what the Google Docs connector's `read_doc` returns) and the
references to swap (the explorer review's `references_full.json`, or the `references.csv` that
`map-charts-to-mdim` writes), and writes the `documents.batchUpdate` requests to send with
`writeControl.writeMode: "SUGGEST"`, so every change lands as a suggestion the doc's owner accepts
or rejects. Nothing here writes to the doc.

Two kinds of occurrence:
- the URL as visible text (chart blocks, prominent links, `url:` lines): the new URL is inserted
  right after the old one, then the old one is deleted, which shows as a single replacement;
- the URL as a link target (span links): the whole run is restyled to the new URL, keeping its
  text. A guided-chart link (`#guide:<url>`) keeps its prefix.

Link targets match the scanned URL up to its spelling (percent-encoding, `http`/`www.`, a trailing
slash): the scan reads the site's copy of the doc, which can spell a URL differently from Google.
Every tab is searched, with its headers, footers and footnotes.

Link restyles come first (they shift no index), then the text edits from the end of the doc
backwards, so no request shifts the indices of the ones after it.

What it can't swap it reports, so nothing is left behind silently:
- NOT FOUND: a scanned URL that isn't in the doc (already swapped, or the doc changed);
- SKIPPED: an occurrence inside an open suggestion, left to the doc's owner;
- ALL CHARTS: a chart in a topic page's All charts block, which lists published charts only, so it
  drops out by itself and needs no swap;
- UNMATCHED: an explorer or chart link in the doc with no swap in the references (e.g. a tab the site's copy
  doesn't have, a URL split across differently formatted runs, or a chart link whose params collide
  with the multidim's dimensions). Swap these by hand.

Its output also carries a `summary` per doc; `suggestions_table.py` turns those into the table of
changes to show the user.

Usage:
    gdoc_suggestions.py --doc <read_doc output> --references <references_full.json or references.csv> --out <requests.json>
"""

import argparse
import csv
import json
import re
from pathlib import Path
from urllib.parse import unquote, urlsplit, urlunsplit

# Characters that can continue a URL: an occurrence followed by one of them is a longer URL
# (e.g. the bare explorer URL inside a URL with params), not this one.
URL_CHARS = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-._~:/?#[]@!$&'*+,;=%")
# URL characters that, followed by a space or the end of the text, close a sentence instead.
TRAILING_PUNCTUATION = set(".,;:!?'")

# Link targets that wrap a chart URL: a guided-chart link is `#guide:<url>`. The prefix stays on the new link.
LINK_PREFIXES = ("#guide:",)


def text_runs(doc: dict) -> list[dict]:
    """Every text run of every tab (body, headers, footers, footnotes), with its index range, text and link."""
    out: list[dict] = []
    # The ArchieML block each run is in: `{.all-charts}` opens one, `{}` closes it.
    block: list[str] = []

    def walk(elems, tab, segment):
        for el in elems or []:
            if "paragraph" in el:
                elements = el["paragraph"].get("elements", [])
                paragraph = "".join((pe.get("textRun") or {}).get("content", "") for pe in elements)
                opener = re.match(r"\s*\{\.([\w-]+)\}\s*$", paragraph)
                if opener:
                    block.append(opener.group(1))
                elif paragraph.strip() == "{}" and block:
                    block.pop()
                offset = 0
                for pe in elements:
                    tr = pe.get("textRun")
                    if tr:
                        style = tr.get("textStyle") or {}
                        out.append(
                            {
                                "tab": tab,
                                "segment": segment,
                                # proto3 leaves out a zero index, as at the start of a footnote
                                "start": pe.get("startIndex", 0),
                                "end": pe["endIndex"],
                                "text": tr["content"],
                                "paragraph": paragraph,
                                # where the run starts in its paragraph's text
                                "offset": offset,
                                "block": block[-1] if block else None,
                                "link": (style.get("link") or {}).get("url"),
                                "suggested": bool(
                                    tr.get("suggestedInsertionIds")
                                    or tr.get("suggestedDeletionIds")
                                    or tr.get("suggestedTextStyleChanges")
                                ),
                            }
                        )
                        offset += len(tr["content"])
            if "table" in el:
                for row in el["table"]["tableRows"]:
                    for cell in row["tableCells"]:
                        walk(cell["content"], tab, segment)

    def tabs(ts):
        for t in ts:
            tab_id = t["tabProperties"]["tabId"]
            document_tab = t["documentTab"]
            walk(document_tab["body"]["content"], tab_id, None)
            # Headers, footers and footnotes are segments of their own: their indices start at 0.
            for kind in ("headers", "footers", "footnotes"):
                for segment_id, segment in (document_tab.get(kind) or {}).items():
                    walk(segment.get("content"), tab_id, segment_id)
            tabs(t.get("childTabs", []))

    tabs(doc["tabs"])
    return out


def is_boundary(text: str, i: int) -> bool:
    """Whether a URL ending just before `text[i]` ends there, rather than going on."""
    after = text[i : i + 1]
    if not after or after not in URL_CHARS:
        return True
    # A full stop or comma closing a sentence: "see ourworldindata.org/explorers/x."
    following = text[i + 1 : i + 2]
    return after in TRAILING_PUNCTUATION and (not following or following not in URL_CHARS)


def text_occurrences(run: dict, url: str) -> list[int]:
    """Offsets of `url` in the run's text where it is the whole URL, not part of a longer one."""
    found, i = [], run["text"].find(url)
    while i != -1:
        before = run["text"][i - 1 : i] if i else ""
        # A block key written without its space, `url:https://...`, still starts the URL.
        after_key = re.search(r"(^|\s)[\w-]*url:$", run["paragraph"][: run["offset"] + i])
        if (not before or before not in URL_CHARS or after_key) and is_boundary(run["text"], i + len(url)):
            found.append(i)
        i = run["text"].find(url, i + 1)
    return found


def split_link(link: str | None) -> tuple[str, str | None]:
    """A link target as (prefix, URL): ("#guide:", "https://...") for a guided-chart link, ("", link) otherwise."""
    for prefix in LINK_PREFIXES:
        if link and link.startswith(prefix):
            return prefix, link[len(prefix) :]
    return "", link


def without_scheme(url: str) -> str:
    """A URL as docs often write it in text: `ourworldindata.org/...`, without `https://`."""
    return url.split("://", 1)[1] if "://" in url else url


def normalize_url(url: str) -> str:
    """A URL in one spelling: decoded, https, no `www.`, no trailing slash on the path."""
    parts = urlsplit(unquote(url.strip()))
    host = parts.netloc.lower().removeprefix("www.")
    path = parts.path.rstrip("/") if parts.path != "/" else parts.path
    return urlunsplit(("https", host, path, parts.query, parts.fragment))


def text_forms(old: str, new: str) -> set[tuple[str, str]]:
    """The ways a doc may write `old` as text, each with the matching way to write `new`."""
    forms = {(old, new), (without_scheme(old), without_scheme(new))}
    decoded = unquote(old)
    if decoded != old:
        forms |= {(decoded, new), (without_scheme(decoded), without_scheme(new))}
    return forms


def _at(run: dict) -> tuple:
    """Where a run is: its tab, segment and start index."""
    return (run["tab"], run["segment"] or "", run["start"])


def url_line_kind(paragraph: str) -> str:
    """What a URL written as text is: a front-matter chart URL, a block's `url:` (an embed, a prominent link) or a URL in the prose."""
    key = paragraph.split(":", 1)[0].strip()
    if key in ("grapher-url", "explorer-url"):
        return key
    return "url" if key == "url" else "prose"


def doc_type(doc: dict) -> str:
    """The gdoc type from the doc's `type:` front-matter line, or "" if it has none."""
    for run in text_runs(doc):
        m = re.match(r"\s*type:\s*([\w-]+)", run["paragraph"])
        if m:
            return m.group(1)
    return ""


def open_suggestions(doc: dict) -> int:
    """How many suggestions the doc already has: "Accept all" would accept them along with ours."""
    ids: set[str] = set()

    def walk(node):
        if isinstance(node, dict):
            for key in ("suggestedInsertionIds", "suggestedDeletionIds"):
                ids.update(node.get(key) or [])
            for key in ("suggestedTextStyleChanges", "suggestedParagraphStyleChanges"):
                ids.update(node.get(key) or {})
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(doc.get("tabs"))
    return len(ids)


def summarize(log: list[dict]) -> dict:
    """The changes by kind: each URL written as text is one, and a run's link restyle counts only if the run shows no such URL."""
    runs: dict[tuple, list[str]] = {}
    for entry in log:
        if entry["kind"] in ("link", "text"):
            wheres = runs.setdefault((entry["at"], entry["swap"]), [])
            if entry["kind"] == "text":
                wheres.append(entry["where"])
    counts: dict[str, int] = {}
    for wheres in runs.values():
        for kind in wheres or ["link"]:
            counts[kind] = counts.get(kind, 0) + 1
    return counts


def count_places(entries: list[dict]) -> int:
    """How many places `entries` are at: each URL in a run's text is one, and a run's link counts only if its text has none."""
    runs: dict[tuple, int] = {}
    for entry in entries:
        runs[entry["at"]] = runs.get(entry["at"], 0) + ("offset" in entry)
    return sum(max(n, 1) for n in runs.values())


def _range(run: dict, start: int, end: int) -> dict:
    rng = {"startIndex": start, "endIndex": end, "tabId": run["tab"]}
    if run["segment"]:
        rng["segmentId"] = run["segment"]
    return rng


def _location(run: dict, index: int) -> dict:
    loc = {"index": index, "tabId": run["tab"]}
    if run["segment"]:
        loc["segmentId"] = run["segment"]
    return loc


def source_paths(urls) -> set[str]:
    """The pages the links point at, from their URLs: `explorers/<slug>` or `grapher/<slug>`."""
    return {m.group(1) for u in urls for m in [re.search(r"/((?:explorers|grapher)/[\w-]+)", u)] if m}


def load_references(path: Path) -> list[dict]:
    """The Google Doc references as {edit_url, old_url, new_url}, from either skill's file.

    `new_url` is None for a chart link whose params collide with the multidim's dimensions: they
    would pick another view, so it is left for a hand swap.
    """
    if path.suffix == ".csv":
        with path.open(newline="", encoding="utf-8") as f:
            return [
                {
                    "edit_url": r["doc_edit_url"],
                    "old_url": r["old_url"],
                    "new_url": None if r["param_collisions"] else r["replacement_url"],
                }
                for r in csv.DictReader(f)
                if r["doc_edit_url"]
            ]
    refs = json.loads(path.read_text())["references"]
    return [r for r in refs if r["surface"].startswith("Google Doc") and r.get("edit_url")]


def build_requests(doc: dict, swaps: dict[str, str], sources: set[str] | None = None) -> tuple[list[dict], list[dict]]:
    """The batchUpdate requests for `swaps` ({old URL: new URL}), and a log of what each one does or can't do.

    `sources` are the pages whose links must not be left behind (default: the ones in `swaps`).
    """
    by_link = {normalize_url(old): (old, new) for old, new in swaps.items()}
    paths = source_paths(swaps) if sources is None else sources
    slug_pattern = re.compile(r"(" + "|".join(map(re.escape, sorted(paths))) + r")(?![\w-])") if paths else None
    restyles, edits, log = [], [], []
    for run in text_runs(doc):
        prefix, link_url = split_link(run["link"])
        link_swap = by_link.get(normalize_url(link_url)) if link_url else None
        occurrences = [
            (old, o, n, off) for old, new in swaps.items() for o, n in text_forms(old, new) for off in text_occurrences(run, o)
        ]
        # Two forms can match at the same place (a decoded URL equal to the URL): keep the longest.
        occurrences = sorted({off: (old, o, n, off) for old, o, n, off in sorted(occurrences, key=lambda x: len(x[1]))}.values(), key=lambda x: x[3])

        if run["suggested"]:
            # Already part of an open suggestion (e.g. from an earlier run): leave it to the owner.
            for old in ({link_swap[0]} if link_swap else set()) | {x[0] for x in occurrences}:
                log.append({"kind": "skipped", "old": old, "text": run["text"]})
            continue

        if link_swap:
            old, new = link_swap
            restyles.append({"updateTextStyle": {"range": _range(run, run["start"], run["end"]), "textStyle": {"link": {"url": prefix + new}}, "fields": "link"}})
            log.append({"kind": "link", "text": run["text"], "old": prefix + link_url, "new": prefix + new, "swap": old, "at": _at(run)})

        covered = []
        for old, old_text, new_text, off in occurrences:
            start = run["start"] + off
            end = start + len(old_text)
            covered.append((off, off + len(old_text)))
            reqs = [{"insertText": {"text": new_text, "location": _location(run, end)}}]
            if run["link"]:
                # Inserted text takes the old link target: point it where the run now links.
                target = prefix + link_swap[1] if link_swap else run["link"]
                reqs.append({"updateTextStyle": {"range": _range(run, end, end + len(new_text)), "textStyle": {"link": {"url": target}}, "fields": "link"}})
            reqs.append({"deleteContentRange": {"range": _range(run, start, end)}})
            edits.append((run["segment"] or "", start, reqs))
            log.append(
                {"kind": "text", "old": old_text, "new": new_text, "swap": old, "at": _at(run), "offset": off, "where": url_line_kind(run["paragraph"])}
            )

        # Links to the source pages that nothing above swaps: report them for a hand swap.
        if slug_pattern is None:
            continue
        # A topic page's All charts block lists published charts only: an unpublished one drops out by itself.
        leftover = "all-charts" if run.get("block") == "all-charts" else "unmatched"
        if link_url and not link_swap and slug_pattern.search(link_url):
            log.append({"kind": leftover, "old": run["link"], "text": run["text"], "at": _at(run)})
        for m in slug_pattern.finditer(run["text"]):
            if not any(a <= m.start() < b for a, b in covered):
                log.append({"kind": leftover, "old": m.group(0), "text": run["text"], "at": _at(run), "offset": m.start()})

    # Within each segment, from the end backwards; segments have independent indices.
    edits.sort(key=lambda e: (e[0], e[1]), reverse=True)
    return restyles + [r for _, _, reqs in edits for r in reqs], log


def kinds_of(log: list[dict], kind: str) -> list[dict]:
    return [e for e in log if e["kind"] == kind]


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--doc", required=True, type=Path, help="read_doc output (JSON)")
    ap.add_argument("--references", required=True, type=Path, help="references_full.json, or references.csv from map-charts-to-mdim")
    ap.add_argument("--out", required=True, type=Path, help="where to write the requests")
    args = ap.parse_args()

    raw = json.loads(args.doc.read_text())
    doc = raw.get("content", raw)
    refs = load_references(args.references)
    swaps = {r["old_url"]: r["new_url"] for r in refs if r["new_url"] and doc["documentId"] in r["edit_url"]}
    requests, log = build_requests(doc, swaps, source_paths(r["old_url"] for r in refs))
    done = [e for e in log if e["kind"] in ("link", "text")]
    seen = {e["swap"] for e in done} | {e["old"] for e in log if e["kind"] == "skipped"}
    not_found = sorted(set(swaps) - seen)
    # What `suggestions_table.py` reports per doc. The requests ignore keys they don't know.
    summary = {
        "title": doc.get("title", ""),
        "type": doc_type(doc),
        "changes": summarize(log),
        "openSuggestions": open_suggestions(doc),
        "skipped": len(kinds_of(log, "skipped")),
        # A link that is also the visible text is reported twice: count the places
        "unmatched": count_places(kinds_of(log, "unmatched")),
        "notFound": len(not_found),
    }
    args.out.write_text(
        json.dumps({"documentId": doc["documentId"], "requiredRevisionId": doc["revisionId"], "requests": requests, "summary": summary}, indent=1)
    )

    print(f"{doc['title']} ({doc['documentId']})")
    print(f"  {len(swaps)} link(s) in references, {len(done)} occurrence(s) found, {len(requests)} request(s)")
    for entry in done:
        print(f"  [{entry['kind']}] {entry['old']}\n      -> {entry['new']}")
    for entry in log:
        if entry["kind"] == "skipped":
            print(f"  SKIPPED (inside an open suggestion, left to the owner): {entry['old']}\n      in: {entry['text']!r}")
        elif entry["kind"] == "all-charts":
            print(f"  ALL CHARTS (in an All charts block, drops out by itself once unpublished): {entry['old']}")
        elif entry["kind"] == "unmatched":
            print(f"  UNMATCHED (link with no swap in the references, swap by hand): {entry['old']}\n      in: {entry['text']!r}")
    for old in not_found:
        print(f"  NOT FOUND (already swapped, or the doc changed since the scan): {old}")


if __name__ == "__main__":
    main()
