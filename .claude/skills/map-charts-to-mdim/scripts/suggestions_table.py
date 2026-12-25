"""The table of Google Docs suggestions to show the user: how many changes each doc got, grouped by page type.

Reads the files `gdoc_suggestions.py --out` wrote, one per doc, and prints a Markdown table:
a group row per page type (topic pages and the homepage first, then articles, data insights,
announcements), and one row per doc with a link to edit it and its changes. A change is one link
or one URL written as text; a URL that is both counts once. Within a group the docs with the most
changes come first.

A doc that already held other suggestions is marked `(don't "Accept all")`, since accepting all
would accept those too. A doc with links left to swap by hand, or none found, says so.

Usage:
    suggestions_table.py <requests JSON>... [--exclude <documentId>...]
"""

import argparse
import json
from pathlib import Path

GROUPS = [
    ("Topic pages and homepage", {"topic-page", "linear-topic-page", "homepage"}),
    ("Articles", {"article", "fragment", "about-page", "author", "profile"}),
    ("Data insights", {"data-insight"}),
    ("Announcements", {"announcement"}),
]
OTHER = "Other pages"

# Each kind of change, as the table names it (singular, plural).
KIND_NAMES = {
    "link": ("link", "links"),
    "url": ("block URL (embed or link block)", "block URLs (embeds or link blocks)"),
    "grapher-url": ("`grapher-url`", "`grapher-url` lines"),
    "explorer-url": ("`explorer-url`", "`explorer-url` lines"),
    "prose": ("URL in the text", "URLs in the text"),
}


def group_of(doc_type: str) -> str:
    return next((name for name, types in GROUPS if doc_type in types), OTHER)


def describe(changes: dict[str, int]) -> str:
    """'1 `grapher-url`, 2 links': the kinds in a fixed order, each with its count."""
    parts = []
    for kind, (one, many) in KIND_NAMES.items():
        n = changes.get(kind, 0)
        if n:
            parts.append(f"{n} {one if n == 1 else many}")
    return ", ".join(parts)


def row(doc: dict) -> tuple[str, str]:
    s = doc["summary"]
    title = (s["title"] or doc["documentId"]).replace("|", "\\|")
    link = f"[{title}](https://docs.google.com/document/d/{doc['documentId']}/edit)"
    if s["openSuggestions"]:
        link += ' (don\'t "Accept all")'
    changes = describe(s["changes"]) or "none"
    left = []
    if s["unmatched"]:
        left.append(f"{s['unmatched']} to swap by hand")
    if s["skipped"]:
        left.append(f"{s['skipped']} inside an open suggestion")
    if s["notFound"]:
        left.append(f"{s['notFound']} not found")
    if left:
        changes += f" ({', '.join(left)})"
    return link, changes


def build_table(docs: list[dict]) -> str:
    """The Markdown table, headed by the number of docs."""
    order = [name for name, _ in GROUPS] + [OTHER]
    by_group: dict[str, list[dict]] = {}
    for doc in docs:
        by_group.setdefault(group_of(doc["summary"]["type"]), []).append(doc)
    total = sum(sum(d["summary"]["changes"].values()) for d in docs)
    lines = [f"All {len(docs)} docs ({total} changes):", "", "| Doc | Changes |", "|---|---|"]
    for name in order:
        members = by_group.get(name)
        if not members:
            continue
        lines.append(f"| **{name}** | |")
        members.sort(key=lambda d: (-sum(d["summary"]["changes"].values()), d["summary"]["title"].lower()))
        lines += ["| {} | {} |".format(*row(d)) for d in members]
    return "\n".join(lines)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("requests", nargs="+", type=Path, help="files written by gdoc_suggestions.py --out")
    ap.add_argument("--exclude", nargs="*", default=[], help="document IDs to leave out, e.g. a doc whose suggestions were held back")
    args = ap.parse_args()

    docs = []
    for path in args.requests:
        doc = json.loads(path.read_text())
        if "summary" not in doc:
            raise SystemExit(f"{path} has no summary: re-run gdoc_suggestions.py on it")
        if doc["documentId"] not in args.exclude:
            docs.append(doc)
    print(build_table(docs))


if __name__ == "__main__":
    main()
