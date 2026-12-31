"""
Find all posts citing a chart and generate scroll-to-text fragment URLs.

This module provides functionality to discover where charts are referenced
in OWID articles (both as embedded charts and hyperlinks) and generate
URLs that scroll directly to those citations.
"""

import json
import re
import unicodedata
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

import streamlit as st
from sqlalchemy import text
from sqlalchemy.orm import Session

# Blocks that show a chart, and their field with its address. Any other block with the address of a chart links to it.
# A data insight has it at the top level of its content, and shows a static image of the chart.
CHART_FIELDS = {
    "chart": "url",
    "key-insight-slide": "url",
    "key-indicator": "datapageUrl",
    "data-insight": "grapher-url",
}


@dataclass
class Citation:
    """A single citation of a chart in an article."""

    type: str  # "embedded", "image" or "hyperlink"
    # Text of a link. None for a chart, and for a box with a link that has no text of its own.
    link_text: str | None
    # The paragraph with the link. If there's no text of a link, the heading (or paragraph) above.
    surrounding_text: str | None
    chart_url: str
    fragment_url: str


@dataclass
class ArticleCitations:
    """Citations of a chart within a single article."""

    slug: str
    title: str | None
    post_type: str
    url: str
    citations: list[Citation]


def extract_text_from_value(value_list: list) -> str:
    """Extract plain text from a text block value list.

    Note: Subscripts/superscripts are kept as plain text (e.g., CO2 not CO₂)
    because browser text fragment matching works on DOM text content. For the same
    reason, the text has the numbers of footnotes.
    """
    text_parts = []
    for item in value_list:
        if isinstance(item, dict):
            # Links, italics, footnotes... have their text in children
            text_parts.append(extract_text_from_value(item["children"]) if "children" in item else item.get("text", ""))
    return "".join(text_parts)


def truncate_to_sentence_or_word(text: str, max_length: int) -> str:
    """Truncate text to max_length, preferring sentence or word boundaries."""
    if len(text) <= max_length:
        return text

    truncated = text[:max_length]

    # Try to end at a sentence boundary (. ! ?)
    for punct in ".!?":
        last_punct = truncated.rfind(punct)
        if last_punct > max_length // 2:  # Don't truncate too much
            return truncated[: last_punct + 1]

    # Fall back to word boundary
    last_space = truncated.rfind(" ")
    if last_space > max_length // 2:
        return truncated[:last_space]

    return truncated


def extract_context_around_link(full_text: str, link_text: str, max_length: int = 200) -> str:
    """Extract text centered around the link text."""
    pos = full_text.find(link_text)
    if pos == -1:
        # Fallback to beginning if link text not found
        return truncate_to_sentence_or_word(full_text, max_length)

    # Calculate window around link
    link_end = pos + len(link_text)
    half_context = (max_length - len(link_text)) // 2

    start = max(0, pos - half_context)
    end = min(len(full_text), link_end + half_context)

    # Adjust if we hit boundaries
    if start == 0:
        end = min(len(full_text), max_length)
    elif end == len(full_text):
        start = max(0, len(full_text) - max_length)

    context = full_text[start:end]

    # Trim to word boundaries at edges
    if start > 0:
        # Trim partial word at start
        first_space = context.find(" ")
        if first_space > 0 and first_space < 20:
            context = context[first_space + 1 :]

    if end < len(full_text):
        # Trim partial word/sentence at end
        # Find last sentence boundary
        last_period = context.rfind(".")
        if last_period > len(context) // 2:
            context = context[: last_period + 1]
        else:
            # Fall back to word boundary
            last_space = context.rfind(" ")
            if last_space > len(context) // 2:
                context = context[:last_space]

    return context


def create_text_fragment_url(base_url: str, full_text: str, link_text: str | None = None, max_length: int = 200) -> str:
    """Create a scroll-to-text fragment URL, centered around link_text if provided."""
    if link_text:
        text_to_highlight = extract_context_around_link(full_text, link_text, max_length)
    else:
        text_to_highlight = truncate_to_sentence_or_word(full_text, max_length)

    # Keep parentheses unencoded (browsers need them literal for text fragments)
    # but encode everything else including hyphens
    encoded = quote(text_to_highlight, safe="()")
    # Hyphens must be encoded as %2D for text fragments to work in browsers
    encoded = encoded.replace("-", "%2D")
    return f"{base_url}#:~:text={encoded}"


def extract_heading_text(heading_obj: dict) -> str:
    """Extract text from a heading object."""
    text_content = heading_obj.get("text", [])
    if isinstance(text_content, list):
        return extract_text_from_value(text_content)
    return str(text_content) if text_content else ""


def heading_to_slug(heading_text: str) -> str:
    """Convert heading text to URL slug (matching OWID's slugification)."""
    slug = _remove_accents(heading_text)
    # OWID also splits names like "JavaScript" and "PPPs" (java-script, pp-ps)
    slug = re.sub(r"(?<=[a-z])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])", "-", slug)
    return re.sub(r"[^a-z0-9]+", "-", slug.lower()).strip("-")


def key_insight_to_slug(title: str) -> str:
    """Convert the title of a key insight to what its URL has. Unlike for headings, OWID drops the punctuation."""
    return re.sub(r"\s+", "-", re.sub(r"[^\w\s-]", "", _remove_accents(title).lower()).strip())


def _remove_accents(text: str) -> str:
    """Replace é with e, and ₂ with 2."""
    return "".join(c for c in unicodedata.normalize("NFKD", text) if not unicodedata.combining(c))


def _url_matches_chart_slug(url: str, chart_slug: str) -> bool:
    """Check if URL matches the exact chart slug (not just a prefix).

    The slug must be followed by end of path, query string, or nothing.
    This prevents '/grapher/foo' from matching '/grapher/foo-bar'.
    """
    pattern = f"/grapher/{chart_slug}"
    if pattern not in url:
        return False
    # Find where the pattern ends
    idx = url.find(pattern)
    end_idx = idx + len(pattern)
    # Check what follows the slug
    if end_idx >= len(url):
        return True  # Slug is at the end
    next_char = url[end_idx]
    # Valid terminators: query string, fragment, or path separator
    return next_char in ("?", "#", "/")


def find_context_above(blocks: list[dict]) -> tuple[str | None, str | None]:
    """Find the heading or text that comes before a chart, given the blocks above it.

    Returns (context_text, heading_slug) - heading_slug is set if a heading was found.
    Prefers headings over text blocks for more reliable anchoring.
    """
    # First, look for a heading (search further back)
    for block in reversed(blocks[-10:]):
        if block["type"] == "heading":
            text = extract_heading_text(block)
            # The supertitle is part of the slug
            return text, heading_to_slug(f"{extract_text_from_value(block.get('supertitle') or [])} {text}")

    # Fall back to nearest text block
    for block in reversed(blocks[-5:]):
        if block["type"] == "text":
            text = extract_text_from_value(block["value"])
            if text:
                return text, None

    return None, None


def build_post_url(base_site_url: str, slug: str, post_type: str) -> str:
    """Build the full URL for a post based on its type.

    Args:
        base_site_url: Base URL for the site (e.g., https://ourworldindata.org)
        slug: Post slug
        post_type: Post type (e.g., 'article', 'data-insight', 'topic-page')

    Returns:
        Full URL like https://ourworldindata.org/data-insights/slug
    """
    # The slug of the homepage isn't part of its address
    if post_type == "homepage":
        return base_site_url
    # Data insights have a different URL structure
    if post_type == "data-insight":
        return f"{base_site_url}/data-insights/{slug}"
    # Profile pages need a country in the URL, use "spain" as placeholder
    if post_type == "profile":
        return f"{base_site_url}/profile/{slug}/spain"
    # Most other types use the slug directly
    return f"{base_site_url}/{slug}"


def find_chart_citations_in_content(content: str, page_url: str, chart_slugs: list[str]) -> list[Citation]:
    """Find all citations of a chart in post content JSON, in any block. Links come after charts.

    Args:
        content: JSON content of the post
        page_url: URL of the post
        chart_slugs: All chart slugs to search for (current slug plus redirect slugs)
    """
    # Profile pages have placeholders for the country
    data = json.loads(content.replace("$entityName", "Spain").replace("$entityCode", "ESP"))
    citations: list[Citation] = []
    # Blocks that come before the current one, including those inside other blocks. For example, the text on the left
    # of a chart.
    above: list[dict] = []

    def is_chart(url: str) -> bool:
        return any(_url_matches_chart_slug(url, slug) for slug in chart_slugs)

    def search(item: Any) -> None:
        if isinstance(item, list):
            if any(isinstance(span, dict) and "spanType" in span for span in item):
                paragraph = extract_text_from_value(item)
                for url, link_text in _find_links(item):
                    if is_chart(url):
                        fragment_url = create_text_fragment_url(page_url, paragraph, link_text)
                        citations.append(Citation("hyperlink", link_text, paragraph, url, fragment_url))
            else:
                for child in item:
                    search(child)
        elif isinstance(item, dict):
            url = _get_block_url(item)
            if is_chart(url):
                citations.append(_cite_block(item, url, above, page_url))
            if "type" in item:
                above.append(item)
            for child in item.values():
                search(child)

    search(data)
    return sorted(citations, key=lambda citation: citation.type == "hyperlink")


def _find_links(spans: list) -> Iterator[tuple[str, str]]:
    """URL and text of the links in a paragraph, including those in italics or bold."""
    for span in spans:
        if isinstance(span, dict) and "children" in span:
            if "url" in span:
                yield span["url"], extract_text_from_value(span["children"])
            yield from _find_links(span["children"])


def _get_block_url(block: dict) -> str:
    """URL that a block shows or links to. Empty if it has none."""
    url = block.get(CHART_FIELDS.get(block.get("type"), "url"))
    if not isinstance(url, str):
        return ""
    # Some data insights have an HTML link instead of a URL
    html_link = re.match(r'<a href="([^"]+)"', url)
    return html_link[1] if html_link else url


def _cite_block(block: dict, url: str, above: list[dict], page_url: str) -> Citation:
    """Citation for a block that shows a chart, or that links to it."""
    block_type = block.get("type")
    if block_type == "data-insight":
        return Citation("image", None, None, url, page_url)
    citation_type = "embedded" if block_type in CHART_FIELDS else "hyperlink"

    # Some blocks have a text of their own: the title of a key insight, the text of a button...
    own_text = block.get("title") or block.get("text")
    if block_type == "key-insight-slide" and own_text:
        fragment_url = f"{page_url}?insight={key_insight_to_slug(own_text)}#key-insights"
        return Citation(citation_type, None, own_text, url, fragment_url)
    if own_text:
        link_text = own_text if citation_type == "hyperlink" else None
        return Citation(citation_type, link_text, own_text, url, create_text_fragment_url(page_url, own_text))

    context, heading_slug = find_context_above(above)
    if heading_slug:
        fragment_url = f"{page_url}#{heading_slug}"
    elif context:
        fragment_url = create_text_fragment_url(page_url, context)
    else:
        fragment_url = page_url
    return Citation(citation_type, None, context, url, fragment_url)


def _get_all_chart_slugs(session: Session, chart_slug: str) -> list[str]:
    """Return the current slug plus all redirect slugs that point to this chart."""
    query = text("""
        SELECT csr.slug
        FROM chart_slug_redirects csr
        JOIN charts c ON csr.chart_id = c.id
        JOIN chart_configs cc ON c.configId = cc.id
        WHERE cc.slug = :chart_slug
    """)
    rows = session.execute(query, {"chart_slug": chart_slug}).fetchall()
    return [chart_slug] + [row[0] for row in rows]


@st.cache_data(show_spinner=False, ttl="1h")
def find_all_citations(_session: Session, chart_slug: str, base_site_url: str) -> list[ArticleCitations]:
    """Find all posts citing the given chart.

    Args:
        _session: Database session (underscore prefix for Streamlit cache)
        chart_slug: The chart's URL slug
        base_site_url: Base URL for the site (e.g., https://ourworldindata.org)

    Returns:
        List of ArticleCitations, one per article that cites the chart
    """
    # Find all posts that reference this chart via posts_gdocs_links,
    # including articles that used old/redirect slugs for this chart.
    # Fragments aren't articles, and have no page of their own.
    all_slugs = _get_all_chart_slugs(_session, chart_slug)

    query = text("""
        SELECT DISTINCT p.id, p.slug, p.type, p.content, p.content->>'$.title' AS title
        FROM posts_gdocs_links l
        JOIN posts_gdocs p ON l.sourceId = p.id
        WHERE l.linkType = 'grapher' AND l.target IN :slugs
        AND p.published = 1
        AND p.type != 'fragment'
    """)

    results = []
    rows = _session.execute(query, {"slugs": tuple(all_slugs)}).fetchall()

    for row in rows:
        _post_id, slug, post_type, content, title = row
        url = build_post_url(base_site_url, slug, post_type)
        citations = find_chart_citations_in_content(content, url, all_slugs)
        if citations:
            results.append(ArticleCitations(slug=slug, title=title, post_type=post_type, url=url, citations=citations))

    return results


@st.cache_data(show_spinner=False, ttl="1h")
def find_articles_with_narrative_charts(
    _session: Session, names: list[str], base_site_url: str
) -> list[tuple[str, ArticleCitations]]:
    """Find all posts showing the given narrative charts, or an image of them if it's a data insight.

    Returns:
        List with the name of a narrative chart and a post, without looking up where in the post it is.
    """
    # Data insights are not in the table of links
    query = text("""
        SELECT l.target, p.slug, p.type, p.content->>'$.title'
        FROM posts_gdocs_links l
        JOIN posts_gdocs p ON l.sourceId = p.id
        WHERE l.linkType = 'narrative-chart' AND l.target IN :names AND p.published = 1
        UNION
        SELECT content->>'$."narrative-chart"', slug, type, content->>'$.title'
        FROM posts_gdocs
        WHERE type = 'data-insight' AND content->>'$."narrative-chart"' IN :names AND published = 1
    """)
    rows = _session.execute(query, {"names": tuple(names)}).fetchall() if names else []
    return [
        (name, ArticleCitations(slug, title, post_type, build_post_url(base_site_url, slug, post_type), citations=[]))
        for name, slug, post_type, title in rows
    ]


def quote_around_link(context: str, link_text: str | None, max_length: int = 100) -> str:
    """Text around a link as markdown, with the text of the link in bold.

    For example "…population meaning their total **annual emissions** are low." Without a link, the start of the text.
    """
    link_text = (link_text or "").strip()
    position = context.find(link_text) if link_text else -1
    if position < 0:
        position, link_text = 0, ""
    before, after = context[:position], context[position + len(link_text) :]

    # As much text before the link as after it, unless one side is short. Only whole words.
    available = max(0, max_length - len(link_text))
    length_before = min(len(before), max(available // 2, available - len(after)))
    length_after = available - length_before
    if length_before < len(before):
        before = "…" + before[len(before) - length_before :].partition(" ")[2]
    if length_after < len(after):
        after = after[:length_after].rpartition(" ")[0] + "…"
    link = f"**{escape_markdown(link_text)}**" if link_text else ""
    return escape_markdown(before) + link + escape_markdown(after)


def escape_markdown(text: str) -> str:
    """Markdown that shows a text as it is, in a single line."""
    for character in "\\`*_[]$<>~":
        text = text.replace(character, f"\\{character}")
    return text.replace("\n", " ")
