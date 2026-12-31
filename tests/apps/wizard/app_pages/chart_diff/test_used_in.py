"""Tests for the list of places that use a chart."""

from types import SimpleNamespace

import pytest


@pytest.fixture
def used_in():
    # Imported here because it takes seconds (see the note in `test_chart_diff.py`)
    from apps.wizard.app_pages.chart_diff import used_in

    return used_in


def _article(slug, *citations, title="An article"):
    from apps.wizard.app_pages.chart_diff.citations import ArticleCitations, Citation

    citations = [
        Citation(kind, link_text, text, url, f"https://site/{slug}#{i}")
        for i, (kind, link_text, text, url) in enumerate(citations)
    ]
    return ArticleCitations(slug, title, "article", "https://site", citations)


def test_an_article_is_listed_once_for_each_view_of_the_chart(used_in):
    article = _article(
        "poverty",
        ("embedded", None, "Around the world", "https://ourworldindata.org/grapher/chart?tab=map"),
        ("hyperlink", "this map", "See this map for more.", "/grapher/chart?tab=map"),
        ("hyperlink", "this chart", "See this chart.", "/grapher/chart"),
    )
    places = used_in.article_places([article], [], [])
    assert [(place.view, len(place.passages)) for place in places] == [("tab=map", 2), ("", 1)]
    assert [place.label for place in places] == ["**An article** `tab=map`", "**An article**"]
    assert places[0].caption == "Embedded and linked · under “Around the world” · and 1 more"
    assert places[1].caption == "Linked · “See **this chart**.”"


def test_passages_of_both_environments_are_put_together(used_in):
    link = ("hyperlink", "chart", "See the chart.", "/grapher/chart")
    # The article has a new paragraph on staging, before the one that production also has
    production = _article("poverty", link)
    staging = _article("poverty", ("hyperlink", "new", "A new link.", "/grapher/chart"), link)
    (place,) = used_in.article_places([production], [staging], [])
    assert [(p.link_text, p.production_url, p.staging_url) for p in place.passages] == [
        ("chart", "https://site/poverty#0", "https://site/poverty#1"),
        ("new", None, "https://site/poverty#0"),
    ]


def test_most_read_articles_come_first(used_in):
    from apps.wizard.app_pages.chart_diff.chart_diff import ArticleRef

    link = ("hyperlink", "chart", "See the chart.", "/grapher/chart")
    articles = [_article("unknown", link), _article("poverty", link), _article("health", link)]
    refs = [
        ArticleRef(f"https://ourworldindata.org/{slug}", "", views)
        for slug, views in (("poverty", 12), ("health", 1234))
    ]
    places = used_in.article_places(articles, [], refs)
    assert [place.caption.split(" · ")[1] for place in places] == [
        "1,234 daily views",
        "12 daily views",
        "“See the **chart**.”",
    ]


def test_profiles_open_with_an_example_country(used_in):
    article = _article("energy", ("embedded", None, "In $entityName", "/grapher/chart?country=~$entityCode"))
    assert used_in.article_places([article], [], [])[0].view == "country=~ESP"


def test_narrative_charts_are_matched_by_their_config(used_in):
    # The same id can be another chart in the other environment
    production = [
        SimpleNamespace(id=1, chartConfigId="a", name="old"),
        SimpleNamespace(id=2, chartConfigId="b", name="b"),
    ]
    staging = [SimpleNamespace(id=1, chartConfigId="a", name="a"), SimpleNamespace(id=2, chartConfigId="c", name="c")]
    places = used_in.narrative_chart_places(production, staging)
    ids = [tuple(chart and chart.chartConfigId for chart in (p.production_chart, p.staging_chart)) for p in places]
    assert [place.name for place in places] == ["a", "b", "c"]
    assert ids == [("a", "a"), ("b", None), (None, "c")]
    assert {place.caption for place in places} == {"Narrative chart"}


def test_quote_around_link():
    from apps.wizard.app_pages.chart_diff.citations import quote_around_link

    text = "Countries with a small population have low annual emissions, even if emissions per person are high."
    assert quote_around_link(text, "annual emissions", 200) == text.replace("annual emissions", "**annual emissions**")
    assert quote_around_link(text, "annual emissions", 50) == "…have low **annual emissions**, even if…"
    # Near one end, there's more of the other side
    assert quote_around_link(text, "Countries", 40) == "**Countries** with a small population have…"
    # Without a link, the start
    assert quote_around_link(text, None, 30) == "Countries with a small…"
    assert quote_around_link("Costs of $5 or *more*", None) == "Costs of \\$5 or \\*more\\*"
