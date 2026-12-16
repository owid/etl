"""Suggest edits in a published article's Google Doc, and check them (item [articles], after the merge).

    article_edits.py build <doc.json> <edits.yml>    # the `update_doc` call that suggests the edits
    article_edits.py pending <doc.json>              # the suggestions waiting in the Doc, with their context
    article_edits.py live <page slug> <edits.yml>    # whether the published page has the new text

`<doc.json>` is the result of the Google Docs connector's `read_doc`, as saved to disk. `<edits.yml>` is a list:

    - context: In 2023, 22% of total foreign aid     # text found once in the Doc, inside one paragraph
      old: "22"                                      # the part of it to replace, found once in the context
      new: "23"
    - link: just 0.37%                               # the linked words, found once
      url: https://ourworldindata.org/grapher/foreign-aid-given-net?time=2023

`build` writes `<edits>.request.json` (`requests` and `writeControl`, always `SUGGEST`, tied to the revision read) and
prints what each edit changes. Positions are UTF-16 and the edits run from the end of the Doc to its start, so none
moves another. When a bare URL is edited, its link follows. It writes nothing when an edit is ambiguous, isn't found, or
touches text someone already has a suggestion on.

After the call, read the Doc again and run `pending`: text that isn't listed there was edited directly, not suggested.
Never accept or reject a suggestion: the user does it.
"""

from __future__ import annotations

import argparse
import html
import json
import re
import sys
import time
from dataclasses import dataclass
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[4]
AROUND = 80  # characters of context shown on each side of a pending suggestion


class EditError(Exception):
    """An edit that can't be placed: the message says which, and why."""


@dataclass
class Run:
    """A stretch of text with one style."""

    text: str
    start: int  # UTF-16 index in the Doc
    url: str | None
    inserted: bool
    deleted: bool
    new_url: str | None  # the link a pending suggestion would give it


@dataclass
class Paragraph:
    tab: str | None
    segment: str  # "" for the body, or a footnote's id
    runs: list[Run]

    @property
    def text(self) -> str:
        return "".join(run.text for run in self.runs)

    def index(self, offset: int) -> int:
        """The Doc's index of the character at `offset` of the paragraph's text."""
        for run in self.runs:
            if offset < len(run.text):
                return run.start + utf16(run.text[:offset])
            offset -= len(run.text)
        raise IndexError(offset)

    def runs_in(self, start: int, end: int) -> list[Run]:
        found, at = [], 0
        for run in self.runs:
            if at < end and at + len(run.text) > start:
                found.append(run)
            at += len(run.text)
        return found


def utf16(text: str) -> int:
    return len(text.encode("utf-16-le")) // 2


def unwrap(data):
    """The Doc inside a saved tool result: the result can be the JSON itself, a `content` field, or text blocks."""
    while not (isinstance(data, dict) and ("tabs" in data or "body" in data)):
        if isinstance(data, str):
            data = json.loads(data)
        elif isinstance(data, dict) and "content" in data:
            data = data["content"]
        elif isinstance(data, list) and data and isinstance(data[0], dict) and "text" in data[0]:
            data = "".join(block.get("text", "") for block in data)
        else:
            raise EditError("this file isn't the result of `read_doc`")
    return data


def paragraphs(doc: dict) -> list[Paragraph]:
    found: list[Paragraph] = []

    def walk(elements, tab, segment):
        for element in elements or []:
            if "paragraph" in element:
                runs = [to_run(e) for e in element["paragraph"].get("elements", []) if "textRun" in e]
                found.append(Paragraph(tab, segment, runs))
            for row in element.get("table", {}).get("tableRows", []):
                for cell in row.get("tableCells", []):
                    walk(cell.get("content"), tab, segment)

    def tabs(items):
        for item in items:
            yield item.get("tabProperties", {}).get("tabId"), item.get("documentTab", {})
            yield from tabs(item.get("childTabs", []))

    for tab, content in tabs(doc["tabs"]) if doc.get("tabs") else [(None, doc)]:
        walk(content.get("body", {}).get("content"), tab, "")
        for segment, note in (content.get("footnotes") or {}).items():
            walk(note.get("content"), tab, segment)
    return found


def to_run(element: dict) -> Run:
    run = element["textRun"]
    style = run.get("textStyle") or {}
    changes = [(c.get("textStyle") or {}).get("link") for c in (run.get("suggestedTextStyleChanges") or {}).values()]
    return Run(
        run["content"],
        element.get("startIndex", 0),
        (style.get("link") or {}).get("url"),
        bool(run.get("suggestedInsertionIds")),
        bool(run.get("suggestedDeletionIds")),
        next((link.get("url") for link in changes if link), None),
    )


def locate(found: list[Paragraph], text: str) -> tuple[Paragraph, int]:
    places = [(p, m.start()) for p in found for m in re.finditer(re.escape(text), p.text)]
    if len(places) != 1:
        hint = (
            " (inside one paragraph; quotes and dashes must be the Doc's own)" if not places else ": give more context"
        )
        raise EditError(f"found {len(places)} times{hint}: {text!r}")
    return places[0]


def build(doc: dict, edits: list[dict]) -> tuple[dict, list[str]]:
    """The arguments of `update_doc` (without the Doc's id), and a line per edit."""
    found = paragraphs(doc)
    placed, problems = [], []
    for edit in edits:
        try:
            placed.append(text_edit(found, edit) if "context" in edit else link_edit(found, edit))
        except EditError as e:
            problems.append(str(e))
    ranges = sorted((p.tab or "", p.segment, start, end) for p, start, end, _, _ in placed)
    for a, b in zip(ranges, ranges[1:]):
        if a[:2] == b[:2] and b[2] < a[3]:
            problems.append(f"two edits overlap, or change the same address, at index {b[2]}: join them in one")
    if problems:
        raise EditError("\n".join(problems))
    placed.sort(key=lambda item: -item[1])
    requests = [request for *_, requests, _ in placed for request in requests]
    control = {"writeMode": "SUGGEST", "requiredRevisionId": doc.get("revisionId")}
    if not control["requiredRevisionId"]:
        raise EditError("the Doc was read without a revisionId: read it again with `read_doc`")
    return {"requests": requests, "writeControl": control}, [line for *_, line in reversed(placed)]


def where(paragraph: Paragraph, **position) -> dict:
    extra = {"tabId": paragraph.tab, "segmentId": paragraph.segment}
    return {**position, **{key: value for key, value in extra.items() if value}}


def untouched(runs: list[Run], what: str) -> None:
    if any(run.inserted or run.deleted or run.new_url for run in runs):
        raise EditError(f"there is already a suggestion on this text, so leave it to its author: {what!r}")


def text_edit(found: list[Paragraph], edit: dict):
    context, old, new = (str(edit.get(key, "")) for key in ("context", "old", "new"))
    if not old or context.count(old) != 1:
        raise EditError(f"`old` ({old!r}) must be once in its context: {context!r}")
    paragraph, at = locate(found, context)
    start = at + context.index(old)
    end = start + len(old)
    runs = paragraph.runs_in(start, end)
    untouched(runs, context)
    first, last = paragraph.index(start), paragraph.index(end - 1) + utf16(old[-1])
    requests = []
    if new:
        # Inserted after the old text, so it takes its style; a suggested deletion keeps its place in the index.
        requests.append({"insertText": {"text": new, "location": where(paragraph, index=last)}})
    requests.append({"deleteContentRange": {"range": where(paragraph, startIndex=first, endIndex=last)}})
    line = f"{context.replace(old, f'[{old} -> {new}]')}"
    run = runs[0]
    if len(runs) == 1 and run.url and run.text.strip() == run.url:
        url = run.url.replace(old, new) if run.url.count(old) == 1 else None
        if url is None:
            raise EditError(f"{old!r} is more than once in this URL: give a longer `old`: {run.url}")
        whole = where(paragraph, startIndex=run.start, endIndex=run.start + utf16(run.text) + utf16(new))
        requests.append({"updateTextStyle": {"textStyle": {"link": {"url": url}}, "fields": "link", "range": whole}})
        line += f" (its link too: {url})"
        # The edit takes the whole address: a second one would set a link without this change.
        first, last = run.start, run.start + utf16(run.text)
    return paragraph, first, last, requests, line


def link_edit(found: list[Paragraph], edit: dict):
    words, url = str(edit.get("link", "")), str(edit.get("url", ""))
    if not words or not url:
        raise EditError(f"an edit needs `context`, `old` and `new`, or `link` and `url`: {edit}")
    paragraph, at = locate(found, words)
    runs = paragraph.runs_in(at, at + len(words))
    untouched(runs, words)
    if not all(run.url for run in runs):
        raise EditError(f"these words aren't all linked: {words!r}")
    first = paragraph.index(at)
    last = paragraph.index(at + len(words) - 1) + utf16(words[-1])
    style = {"textStyle": {"link": {"url": url}}, "fields": "link"}
    request = {"updateTextStyle": {**style, "range": where(paragraph, startIndex=first, endIndex=last)}}
    return paragraph, first, last, [request], f"{words}: link {runs[0].url} -> {url}"


def pending(doc: dict) -> list[str]:
    """A line per paragraph with suggestions: `{+added+}`, `[-removed-]`, and the links that would change."""
    lines = []
    for paragraph in paragraphs(doc):
        text, links = "", []
        for run in paragraph.runs:
            mark = ("{+", "+}") if run.inserted else ("[-", "-]") if run.deleted else ("", "")
            text += mark[0] + run.text + mark[1]
            if run.new_url:
                links.append(f"{run.text.strip()}: link {run.url} -> {run.new_url}")
        marks = (
            [m.start() for m in re.finditer(r"\{\+|\[-", text)]
            if any(r.inserted or r.deleted for r in paragraph.runs)
            else []
        )
        if marks:
            lines.append(text[max(0, marks[0] - AROUND) : marks[-1] + 2 * AROUND].strip())
        lines += links
    return lines


def plain(text: str) -> str:
    """Text as compared with a page: one space between words, straight quotes."""
    return " ".join(text.translate(str.maketrans("“”‘’ ", "\"\"'' ")).split())


def on_page(page: str, edits: list[dict]) -> list[tuple[bool, str]]:
    """For each edit, whether the page's HTML has the new text, or the new link, and no longer the old."""
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(page, "lxml")
    links = {html.unescape(a["href"]) for a in soup.find_all(href=True)} | {f["src"] for f in soup.find_all(src=True)}
    anchors = [(plain(a.get_text()), a["href"]) for a in soup.find_all("a", href=True)]
    links |= {f["data-grapher-src"] for f in soup.find_all(attrs={"data-grapher-src": True})}
    for tag in soup(["script", "style"]):
        tag.decompose()
    text = plain(soup.get_text())
    results = []
    for edit in edits:
        if "context" in edit:
            before, after = edit["context"], edit["context"].replace(str(edit["old"]), str(edit["new"]))
            if before.startswith("http"):
                ok = any(link.startswith(after) for link in links) and before not in links
            else:
                ok = plain(after) in text and (plain(before) not in text or plain(before) in plain(after))
            results.append((ok, after))
        else:
            # The link of those words, since the same address can be elsewhere on the page.
            ok = any(url == edit["url"] for words, url in anchors if plain(edit["link"]) in words)
            results.append((ok, f"{edit['link']}: {edit['url']}"))
    return results


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    for name, arguments in (("build", ("doc", "edits")), ("pending", ("doc",)), ("live", ("page", "edits"))):
        command = commands.add_parser(name)
        for argument in arguments:
            command.add_argument(argument, type=str if argument == "page" else Path)
    args = parser.parse_args(argv)
    edits = yaml.safe_load(args.edits.read_text()) if "edits" in args else []
    try:
        if args.command == "build":
            doc = unwrap(args.doc.read_text())
            request, lines = build(doc, edits)
            out = args.edits.with_suffix(".request.json")
            out.write_text(json.dumps(request, ensure_ascii=False))
            print(f"{len(lines)} edit(s), in the Doc's order:")
            print("\n".join(f"- {line}" for line in lines))
            print(f"Call `update_doc` with the Doc's id and the `requests` and `writeControl` of {out}.")
            return 0
        if args.command == "pending":
            lines = pending(unwrap(args.doc.read_text()))
            print(f"{len(lines)} pending suggestion(s)." if lines else "No pending suggestion in the Doc.")
            print("\n".join(f"- {line}" for line in lines))
            return 0
    except EditError as e:
        print(f"Nothing written:\n{e}")
        return 1
    sys.path.insert(0, str(ROOT))
    from etl.http import session

    url = f"https://ourworldindata.org/{args.page.strip('/')}"
    response = session.get(url, params={"nocache": int(time.time())}, timeout=60)
    response.raise_for_status()
    results = on_page(response.text, edits)
    for ok, line in results:
        print(f"- {'live' if ok else 'NOT on the page'}: {line}")
    missing = sum(not ok for ok, _ in results)
    print(f"{url}: {missing} of {len(results)} edit(s) not live." if missing else f"{url}: every edit is live.")
    if missing:
        print("Either its suggestion wasn't accepted, or the page wasn't republished since.")
    return 1 if missing else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
