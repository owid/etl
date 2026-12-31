"""
Find all posts citing a chart and generate scroll-to-text fragment URLs.

This module provides functionality to discover where charts are referenced
in OWID articles (both as embedded charts and hyperlinks) and generate
URLs that scroll directly to those citations.
"""

import json
import re
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

import streamlit as st
from sqlalchemy import text
from sqlalchemy.orm import Session


@dataclass
class Citation:
    """A single citation of a chart in an article."""

    type: str  # "embedded" or "hyperlink"
    link_text: str | None
    surrounding_text: str | None
    chart_url: str
    fragment_url: str


@dataclass
class ArticleCitations:
    """Citations of a chart within a single article."""

    slug: str
    title: str | None
    post_type: str
    base_url: str
    citations: list[Citation]

    @property
    def url(self) -> str:
        return f"{self.base_url}/{self.slug}"


def extract_text_from_value(value_list: list) -> str:
    """Extract plain text from a text block value list.

    Note: Subscripts/superscripts are kept as plain text (e.g., CO2 not CO₂)
    because browser text fragment matching works on DOM text content.
    """
    text_parts = []
    for item in value_list:
        if isinstance(item, dict):
            span_type = item.get("spanType")
            if span_type == "span-simple-text":
                text_parts.append(item.get("text", ""))
            elif span_type == "span-link":
                # Recursively extract text from link children
                children = item.get("children", [])
                if children:
                    text_parts.append(extract_text_from_value(children))
            elif span_type in ("span-subscript", "span-superscript"):
                # Recursively extract text from subscript/superscript children
                children = item.get("children", [])
                if children:
                    text_parts.append(extract_text_from_value(children))
            elif "text" in item:
                text_parts.append(item["text"])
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


# Unicode subscript/superscript to ASCII mapping
UNICODE_SUB_SUPER_MAP = str.maketrans(
    {
        "₀": "0",
        "₁": "1",
        "₂": "2",
        "₃": "3",
        "₄": "4",
        "₅": "5",
        "₆": "6",
        "₇": "7",
        "₈": "8",
        "₉": "9",
        "⁰": "0",
        "¹": "1",
        "²": "2",
        "³": "3",
        "⁴": "4",
        "⁵": "5",
        "⁶": "6",
        "⁷": "7",
        "⁸": "8",
        "⁹": "9",
    }
)


def heading_to_slug(heading_text: str) -> str:
    """Convert heading text to URL slug (matching OWID's slugification)."""
    slug = heading_text.lower()
    # Convert Unicode subscript/superscript numbers to regular digits
    slug = slug.translate(UNICODE_SUB_SUPER_MAP)
    # Replace apostrophes and similar with hyphens (OWID keeps them as separators)
    # Include: straight apostrophe ', left single quote ', right single quote '
    slug = re.sub(r"['\u2018\u2019]", "-", slug)
    # Replace other special chars (not hyphens, spaces, or word chars) with nothing
    slug = re.sub(r"[^\w\s-]", "", slug)
    # Replace spaces and underscores with hyphens
    slug = re.sub(r"[\s_]+", "-", slug)
    # Collapse multiple hyphens
    slug = re.sub(r"-+", "-", slug)
    slug = slug.strip("-")
    return slug


def _replace_entity_placeholders_for_slug(text: str) -> str:
    """Replace entity placeholders with Spain before slugifying.

    This ensures apostrophes in "Spain's" are properly converted to hyphens.
    """
    return text.replace("$entityName", "Spain").replace("$entityCode", "ESP")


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


def find_context_before_chart(body: list, chart_index: int) -> tuple[str | None, str | None]:
    """Find heading or text content before a chart in the body.

    Returns (context_text, heading_slug) - heading_slug is set if a heading was found.
    Prefers headings over text blocks for more reliable anchoring.
    """
    # First, look for a heading (search further back)
    for i in range(chart_index - 1, max(0, chart_index - 10) - 1, -1):
        item = body[i]
        if isinstance(item, dict) and item.get("type") == "heading":
            text = extract_heading_text(item)
            # Replace entity placeholders before slugifying so apostrophes are handled correctly
            text_for_slug = _replace_entity_placeholders_for_slug(text)
            slug = heading_to_slug(text_for_slug)
            return text, slug

    # Fall back to nearest text block
    for i in range(chart_index - 1, max(0, chart_index - 5) - 1, -1):
        item = body[i]
        if isinstance(item, dict) and item.get("type") == "text":
            value = item.get("value", [])
            if isinstance(value, list):
                text = extract_text_from_value(value)
                if text:
                    return text, None

    return None, None


def _build_post_url(base_site_url: str, slug: str, post_type: str) -> str:
    """Build the full URL for a post based on its type.

    Args:
        base_site_url: Base URL for the site (e.g., https://ourworldindata.org)
        slug: Post slug
        post_type: Post type (e.g., 'article', 'data-insight', 'topic-page')

    Returns:
        Full URL like https://ourworldindata.org/data-insights/slug
    """
    # Data insights have a different URL structure
    if post_type == "data-insight":
        return f"{base_site_url}/data-insights/{slug}"
    # Profile pages need a country in the URL, use "spain" as placeholder
    if post_type == "profile":
        return f"{base_site_url}/profile/{slug}/spain"
    # Most other types use the slug directly
    return f"{base_site_url}/{slug}"


def find_chart_citations_in_content(
    content: str, slug: str, chart_slugs: list[str], base_site_url: str, post_type: str
) -> list[Citation]:
    """Find all citations of a chart in post content JSON.

    Args:
        content: JSON content of the post
        slug: Post slug
        chart_slugs: All chart slugs to search for (current slug plus redirect slugs)
        base_site_url: Base URL for the site (e.g., https://ourworldindata.org)
        post_type: Post type (e.g., 'article', 'data-insight')
    """
    citations = []
    try:
        data = json.loads(content)
    except json.JSONDecodeError:
        return citations

    base_url = _build_post_url(base_site_url, slug, post_type)
    body = data.get("body", [])
    seen_urls: set[str] = set()  # Track URLs to avoid duplicates

    # First pass: find embedded charts in body with their context
    for i, item in enumerate(body):
        if isinstance(item, dict) and item.get("type") == "chart":
            url = item.get("url", "")
            if any(_url_matches_chart_slug(url, s) for s in chart_slugs):
                # Find heading or text before chart
                context, heading_slug = find_context_before_chart(body, i)
                if heading_slug:
                    # Use anchor fragment if we found a heading
                    fragment_url = f"{base_url}#{heading_slug}"
                elif context:
                    # Fall back to text fragment
                    fragment_url = create_text_fragment_url(base_url, context, context)
                else:
                    fragment_url = base_url
                citations.append(
                    Citation(
                        type="embedded",
                        link_text=None,
                        surrounding_text=context,
                        chart_url=url,
                        fragment_url=fragment_url,
                    )
                )

    # Second pass: find hyperlinks in all text blocks
    def search_hyperlinks(obj: Any, parent_text: str | None = None) -> None:
        if isinstance(obj, dict):
            # Check if this is a text block - capture its text for context
            if obj.get("type") == "text" and "value" in obj:
                value = obj["value"]
                if isinstance(value, list):
                    full_text = extract_text_from_value(value)
                    for item in value:
                        if isinstance(item, dict) and item.get("spanType") == "span-link":
                            url = item.get("url", "")
                            if any(_url_matches_chart_slug(url, s) for s in chart_slugs):
                                link_text = extract_text_from_value(item.get("children", []))
                                if url not in seen_urls:
                                    seen_urls.add(url)
                                    citations.append(
                                        Citation(
                                            type="hyperlink",
                                            link_text=link_text,
                                            surrounding_text=full_text,
                                            chart_url=url,
                                            fragment_url=create_text_fragment_url(base_url, full_text, link_text),
                                        )
                                    )
            # Check for standalone span-links (e.g., in additional-charts)
            elif obj.get("spanType") == "span-link":
                url = obj.get("url", "")
                if any(f"/grapher/{s}" in url for s in chart_slugs) and url not in seen_urls:
                    seen_urls.add(url)
                    link_text = extract_text_from_value(obj.get("children", []))
                    # Use link text itself as context if no parent text
                    context = parent_text or link_text
                    citations.append(
                        Citation(
                            type="hyperlink",
                            link_text=link_text,
                            surrounding_text=context,
                            chart_url=url,
                            fragment_url=create_text_fragment_url(base_url, context, link_text),
                        )
                    )
            for v in obj.values():
                search_hyperlinks(v, parent_text)
        elif isinstance(obj, list):
            for item in obj:
                search_hyperlinks(item, parent_text)

    search_hyperlinks(data)

    return citations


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
    all_slugs = _get_all_chart_slugs(_session, chart_slug)

    query = text("""
        SELECT DISTINCT p.id, p.slug, p.type, p.content, p.content->>'$.title' AS title
        FROM posts_gdocs_links l
        JOIN posts_gdocs p ON l.sourceId = p.id
        WHERE l.linkType = 'grapher' AND l.target IN :slugs
        AND p.published = 1
    """)

    results = []
    rows = _session.execute(query, {"slugs": tuple(all_slugs)}).fetchall()

    for row in rows:
        _post_id, slug, post_type, content, title = row
        citations = find_chart_citations_in_content(content, slug, all_slugs, base_site_url, post_type)
        if citations:
            results.append(
                ArticleCitations(
                    slug=slug,
                    title=title,
                    post_type=post_type,
                    base_url=base_site_url,
                    citations=citations,
                )
            )

    return results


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


def replace_entity_placeholders(text: str) -> str:
    """Replace entity placeholders with Spain as example country.

    Profile pages use placeholders like $entityName, $entityCode that get
    resolved client-side. We replace them with Spain for preview purposes.
    """
    return (
        text.replace("$entityName", "Spain")
        .replace("$entityCode", "ESP")
        .replace("entityname", "spain")  # For slugified headings
    )
