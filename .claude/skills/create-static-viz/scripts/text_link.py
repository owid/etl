"""Print a link that opens a page with one of its sentences highlighted.

For the table of proposed text corrections in a review request, so each row opens on the sentence it is about.

Usage:
    text_link.py <page url> "<the sentence, as the page has it>" [--html <saved page>]

It checks that the page has the sentence, inside one paragraph or list item (a highlight cannot start in one and be
found in another), and fails if it doesn't. If the sentence is there more than once, the link goes to the first one and
the script says so: give more of the sentence when another one is meant.

On a topic page, a sentence inside a key insight is hidden until its slide is open, so the link opens the slide too. The
page opens it after loading, and the browser may have looked for the sentence by then: the right slide always opens, and
the highlight sometimes doesn't show. Elsewhere it does. A browser highlights only after a click on the link, not when a
script opens it.
"""

import argparse
import re
import sys
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import quote, urlsplit, urlunsplit

# Beyond this, the link names the first and the last words of the sentence instead of all of it.
LONG = 120
INLINE = {"a", "abbr", "b", "cite", "code", "em", "i", "mark", "small", "span", "strong", "sub", "sup", "u"}
HIDDEN = {"script", "style", "template", "noscript", "head"}
# Characters a person types differently from how the page prints them, each one for one.
TYPED = str.maketrans({"“": '"', "”": '"', "‘": "'", "’": "'", "\xa0": " "})


class Blocks(HTMLParser):
    """Collect the text of each block of a page, with the id of the key insight slide that holds it."""

    def __init__(self) -> None:
        super().__init__()
        self.blocks: list[tuple[str, str | None]] = []
        self.open: list[tuple[str, bool]] = []
        self.insight: str | None = None
        self.text = ""

    def flush(self) -> None:
        text = re.sub(r"\s+", " ", self.text).strip()
        if text:
            self.blocks.append((text, self.insight))
        self.text = ""

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag not in INLINE:
            self.flush()
        values = dict(attrs)
        slide = tag == "div" and "slide" in (values.get("class") or "").split()
        self.open.append((tag, slide))
        # The slide's own heading names it in the page's `insight` parameter.
        if tag == "h4" and self.insight is None and any(is_slide for _, is_slide in self.open):
            self.insight = values.get("id")

    def handle_endtag(self, tag: str) -> None:
        if tag not in INLINE:
            self.flush()
        if tag not in [name for name, _ in self.open]:
            return
        while self.open:
            name, slide = self.open.pop()
            if slide:
                self.insight = None
            if name == tag:
                return

    def handle_data(self, data: str) -> None:
        if not any(name in HIDDEN for name, _ in self.open):
            self.text += data


def encode(text: str) -> str:
    """Encode for a text fragment, where a bare hyphen or comma would be read as syntax."""
    return quote(text, safe="").replace("-", "%2D")


def text_link(url: str, html: str, sentence: str) -> tuple[str, int]:
    """Return the link, and how many times the page has the sentence."""
    parser = Blocks()
    parser.feed(html)
    parser.flush()
    wanted = re.sub(r"\s+", " ", sentence.translate(TYPED)).strip()
    if not wanted:
        sys.exit("The sentence is empty.")
    found = [
        (text[start : start + len(wanted)], insight)
        for text, insight in parser.blocks
        for start in [match.start() for match in re.finditer(re.escape(wanted), text.translate(TYPED))]
    ]
    if not found:
        sys.exit(
            f"Not on the page, in one paragraph: {sentence!r}. Copy it from the live page, not from the Google Doc."
        )
    # The page's own characters, since a browser may not match a straight quote to a curly one.
    text, insight = found[0]
    words = text.split(" ")
    target = encode(text)
    if len(text) > LONG and len(words) > 16:
        target = f"{encode(' '.join(words[:8]))},{encode(' '.join(words[-5:]))}"
    parts = urlsplit(url)
    query, anchor = (f"insight={insight}", "key-insights") if insight else (parts.query, "")
    return f"{urlunsplit((parts.scheme, parts.netloc, parts.path, query, ''))}#{anchor}:~:text={target}", len(found)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("url")
    parser.add_argument("sentence")
    parser.add_argument("--html", type=Path, help="read the page from this file instead of fetching it")
    args = parser.parse_args()
    if args.html:
        html = args.html.read_text()
    else:
        from etl.http import session

        response = session.get(args.url, timeout=30)
        response.raise_for_status()
        response.encoding = "utf-8"
        html = response.text
    link, count = text_link(args.url, html, args.sentence)
    if count > 1:
        print(f"WARNING: the page has this {count} times. The link goes to the first.", file=sys.stderr)
    print(link)


if __name__ == "__main__":
    main()
