"""Tests for the search of a chart in the content of an article."""

import json
from urllib.parse import unquote

import pytest

PAGE = "https://ourworldindata.org/article"
CHART = "https://ourworldindata.org/grapher/life-expectancy"


def _find(*body, **content):
    from apps.wizard.app_pages.chart_diff.citations import find_chart_citations_in_content

    content = json.dumps({"type": "article", "body": body, **content})
    citations = find_chart_citations_in_content(content, PAGE, ["life-expectancy", "old-slug"])
    return [
        (c.type, c.link_text, c.surrounding_text, c.chart_url, c.fragment_url.removeprefix(PAGE)) for c in citations
    ]


def _span(text, kind="simple-text", **fields):
    if kind == "simple-text":
        return {"spanType": "span-simple-text", "text": text}
    return {"spanType": f"span-{kind}", "children": [_span(text)], **fields}


def _text(*spans):
    return {"type": "text", "value": [_span(span) if isinstance(span, str) else span for span in spans]}


def _heading(text):
    return {"type": "heading", "level": 2, "text": [_span(text)]}


def test_charts_inside_other_blocks():
    # The usual layout of a topic page: text on the left, chart on the right
    columns = {
        "type": "sticky-right",
        "left": [_heading("HIV/AIDS lowers life expectancy"), _text("Some text.")],
        "right": [{"type": "chart", "url": f"{CHART}?tab=map"}],
    }
    story = {"type": "chart-story", "items": [{"chart": {"type": "chart", "url": f"{PAGE}/grapher/old-slug"}}]}
    assert _find(_heading("Introduction"), columns, _heading("A story"), story) == [
        ("embedded", None, "HIV/AIDS lowers life expectancy", f"{CHART}?tab=map", "#hiv-aids-lowers-life-expectancy"),
        ("embedded", None, "A story", f"{PAGE}/grapher/old-slug", "#a-story"),
    ]


def test_only_the_chart_itself():
    urls = [f"{CHART}-by-sex", "https://ourworldindata.org/grapher/population", f"{CHART}#sources"]
    assert [citation[3] for citation in _find(*({"type": "chart", "url": url} for url in urls))] == [f"{CHART}#sources"]


def test_text_above_a_chart_without_headings():
    ((_, _, context, _, fragment),) = _find(_text("People live longer."), {"type": "chart", "url": CHART})
    assert (context, fragment) == ("People live longer.", "#:~:text=People%20live%20longer.")


def test_a_data_insight_shows_an_image():
    # The address is sometimes an HTML link
    for url in (CHART, f'<a href="{CHART}">{CHART}</a>'):
        assert _find(_text("Text"), type="data-insight", **{"grapher-url": url}) == [("image", None, None, CHART, "")]


def test_blocks_with_a_title():
    slide = {"type": "key-insight-slide", "title": "Women’s rights: 99.9% better", "url": CHART}
    indicator = {"type": "key-indicator", "title": "How long do people live?", "datapageUrl": CHART}
    button = {"type": "cta", "text": "Explore", "url": CHART}
    assert _find({"type": "key-insights", "insights": [slide]}, indicator, button) == [
        ("embedded", None, slide["title"], CHART, "?insight=womens-rights-999-better#key-insights"),
        ("embedded", None, indicator["title"], CHART, "#:~:text=How%20long%20do%20people%20live%3F"),
        ("hyperlink", "Explore", "Explore", CHART, "#:~:text=Explore"),
    ]


def test_links_in_a_paragraph():
    paragraph = _text(
        "People ",
        _span("live", "link", url=CHART),
        " ",
        _span("much", "italic"),
        " longer",
        {"spanType": "span-bold", "children": [_span(" than before", "link", url=CHART)]},
        _span("1", "ref", url="#note-1"),
        ".",
    )
    text = "People live much longer than before1."
    fragment = "#:~:text=People%20live%20much%20longer%20than%20before1."
    assert _find(paragraph) == [
        ("hyperlink", "live", text, CHART, fragment),
        ("hyperlink", " than before", text, CHART, fragment),
    ]


def test_links_come_after_charts():
    link, box = _text(_span("this chart", "link", url=CHART)), {"type": "prominent-link", "url": CHART}
    citations = _find(_heading("Health"), link, box, {"type": "chart", "url": CHART})
    assert [citation[:3] for citation in citations] == [
        ("embedded", None, "Health"),
        ("hyperlink", "this chart", "this chart"),
        ("hyperlink", None, "Health"),
    ]


def test_profiles_have_an_example_country():
    chart = {"type": "chart", "url": f"{CHART}?country=~$entityCode"}
    ((_, _, context, url, fragment),) = _find(_heading("Life in $entityName"), chart)
    assert (context, url, fragment) == ("Life in Spain", f"{CHART}?country=~ESP", "#life-in-spain")


@pytest.mark.parametrize(
    "text, slug",
    [
        ("CO₂ emissions: 1.5°C or 2°C?", "co2-emissions-1-5-c-or-2-c"),
        ("What’s next?", "what-s-next"),
        ("Bien-être et santé", "bien-etre-et-sante"),
        ("Why PPPs matter", "why-pp-ps-matter"),
    ],
)
def test_heading_to_slug(text, slug):
    # Slugs of the site
    from apps.wizard.app_pages.chart_diff.citations import heading_to_slug

    assert heading_to_slug(text) == slug


def test_text_fragment_url_is_safe_in_a_markdown_link():
    """An excerpt can start or end inside parentheses, and an unbalanced one would end the markdown link early."""
    from apps.wizard.app_pages.chart_diff.citations import create_text_fragment_url

    text = "(as you can see here) and there was no trend (or a well-hidden one"
    url = create_text_fragment_url(PAGE, text, link_text="here")
    base_url, fragment = url.split("#:~:text=")
    assert base_url == PAGE
    assert not set(fragment) & set("()- ")
    assert unquote(fragment) == text
