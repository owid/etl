"""Where a chart is used: narrative charts based on it, and articles that embed it or link to it.

An article usually opens the chart in a view of its own: other countries, another period, the map... So does a narrative
chart, which is a copy of the chart with some settings of its own. `st_show_used_in` lists these places, and shows both
versions of the chart as the selected one does.
"""

import json
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import unquote_plus

import streamlit as st
from sqlalchemy import text
from sqlalchemy.orm import Session

import etl.grapher.model as gm
from apps.wizard.app_pages.chart_diff.chart_diff import ArticleRef, ChartDiff
from apps.wizard.app_pages.chart_diff.citations import (
    ArticleCitations,
    escape_markdown,
    find_all_citations,
    quote_around_link,
    replace_entity_placeholders,
)
from apps.wizard.app_pages.chart_diff.utils import SOURCE, TARGET
from apps.wizard.utils.components import grapher_chart
from etl.config import OWIDEnv

# Beyond this many places, their list scrolls. As high as the charts next to it.
MAX_PLACES = 6
LIST_HEIGHT = 640

# Characters of a passage that the list shows
PASSAGE_LENGTH = 110


@dataclass
class Passage:
    """A passage of an article with the chart, or with a link to it."""

    is_embedded: bool
    # The paragraph with the link. For an embedded chart, the heading (or paragraph) above it.
    text: str | None
    link_text: str | None
    # The article in each environment, scrolled to the passage
    production_url: str | None = None
    staging_url: str | None = None


@dataclass
class Place:
    """A narrative chart, or an article that opens the chart in some view."""

    name: str
    # Query string that the article opens the chart with. Empty if it's as published.
    view: str = ""
    passages: list[Passage] = field(default_factory=list)
    # The article with its number of readers, if known
    article_ref: ArticleRef | None = None
    # The narrative chart in each environment. None for articles.
    production_chart: gm.NarrativeChart | None = None
    staging_chart: gm.NarrativeChart | None = None

    @property
    def is_narrative_chart(self) -> bool:
        return self.production_chart is not None or self.staging_chart is not None

    @property
    def label(self) -> str:
        """Name and view. Different for every place, because the list tells them apart by it."""
        return f"**{escape_markdown(self.name)}**" + (f" `{unquote_plus(self.view)}`" if self.view else "")

    @property
    def caption(self) -> str:
        """How the chart is used there."""
        if self.is_narrative_chart:
            return "Narrative chart"
        kinds = {passage.is_embedded for passage in self.passages}
        parts = ["Embedded and linked" if len(kinds) == 2 else "Embedded" if kinds == {True} else "Linked"]
        if self.article_ref:
            parts.append(f"{self.article_ref.views_daily_pretty} daily views")
        first = self.passages[0]
        if first.text:
            quote = quote_around_link(first.text, first.link_text, PASSAGE_LENGTH)
            parts.append(f"under “{quote}”" if first.is_embedded else f"“{quote}”")
        if len(self.passages) > 1:
            parts.append(f"and {len(self.passages) - 1} more")
        return " · ".join(parts)


def article_places(
    production: list[ArticleCitations], staging: list[ArticleCitations], article_refs: list[ArticleRef]
) -> list[Place]:
    """Articles that embed a chart or link to it, once for each view of the chart, the most read ones first."""
    refs = {ref.url.rstrip("/").rsplit("/", 1)[-1]: ref for ref in article_refs}
    places: dict[tuple[str, str], Place] = {}
    for is_production, articles in ((True, production), (False, staging)):
        for article in articles:
            for citation in article.citations:
                view = replace_entity_placeholders(citation.chart_url).partition("#")[0].partition("?")[2]
                place = places.setdefault(
                    (article.slug, view),
                    Place(article.title or article.slug, view, article_ref=refs.get(article.slug)),
                )
                passage = Passage(citation.type == "embedded", citation.surrounding_text, citation.link_text)
                # The same passage in the other environment
                known = next((p for p in place.passages if _is_same(p, passage)), None)
                if known is None:
                    place.passages.append(passage)
                    known = passage
                url = replace_entity_placeholders(citation.fragment_url)
                if is_production:
                    known.production_url = known.production_url or url
                else:
                    known.staging_url = known.staging_url or url
    return sorted(
        places.values(), key=lambda place: place.article_ref.views_daily if place.article_ref else 0, reverse=True
    )


def narrative_chart_places(production: list[gm.NarrativeChart], staging: list[gm.NarrativeChart]) -> list[Place]:
    """Narrative charts of either environment. The id of their config is what identifies them in both."""
    places = {chart.chartConfigId: Place(chart.name, staging_chart=chart) for chart in staging}
    for chart in production:
        places.setdefault(chart.chartConfigId, Place(chart.name)).production_chart = chart
    return sorted(places.values(), key=lambda place: place.name)


def st_show_used_in(diff: ChartDiff, source_session: Session, target_session: Session, sync_key: str | None) -> None:
    """List the places that use a chart, and compare both versions of the chart as the selected place shows it."""
    with st.spinner("Looking for the places that use this chart..."):
        places = narrative_chart_places(
            _narrative_charts(target_session, diff.target_chart), _narrative_charts(source_session, diff.source_chart)
        )
        num_narrative_charts = len(places)
        production = find_all_citations(target_session, diff.slug, TARGET.site)
        staging = find_all_citations(source_session, diff.slug, SOURCE.site)
        places += article_places(production, staging, diff.article_refs)
    if not places:
        st.caption("No articles or narrative charts use this chart.")
        return

    num_articles = len({article.slug for article in [*production, *staging]})
    counts = [
        f"{num} {name}{'' if num == 1 else 's'}"
        for num, name in ((num_narrative_charts, "narrative chart"), (num_articles, "article"))
        if num
    ]
    col_list, col_charts = st.columns([1, 3])
    with col_list, st.container(height=LIST_HEIGHT if len(places) > MAX_PLACES else "content", border=False):
        position = st.radio(
            f"Used in {' and '.join(counts)}",
            options=range(len(places)),
            format_func=lambda i: places[i].label,
            captions=[place.caption for place in places],
            key=f"used-in-{diff.chart_id}",
        )
    with col_charts:
        _show_place(places[position], diff, source_session, target_session, sync_key)


def _show_place(
    place: Place, diff: ChartDiff, source_session: Session, target_session: Session, sync_key: str | None
) -> None:
    """Both versions of the chart as they are in a place, and the passages of the article about it."""
    sides: list[tuple[str, OWIDEnv, Callable[[], dict[str, Any] | None], str | None]] = []
    if diff.target_chart is not None:
        sides.append(
            (
                "Production",
                TARGET,
                lambda: _config(place, diff.target_chart, place.production_chart, target_session),
                _url(place, TARGET, place.production_chart, [p.production_url for p in place.passages]),
            )
        )
    sides.append(
        (
            "New version",
            SOURCE,
            lambda: _config(place, diff.source_chart, place.staging_chart, source_session),
            _url(place, SOURCE, place.staging_chart, [p.staging_url for p in place.passages]),
        )
    )
    for column, (name, env, get_config, url) in zip(st.columns(len(sides)), sides):
        with column:
            with st.container(horizontal=True, horizontal_alignment="distribute", vertical_alignment="center"):
                st.markdown(f"**{name}**" if env is TARGET else f":green[**{name}**]")
                if url:
                    label = ":material/edit: Edit" if place.is_narrative_chart else ":material/open_in_new: Article"
                    st.markdown(f"[{label}]({url})")
            config = get_config()
            if config is None:
                st.info(f"This narrative chart isn't in {'production' if env is TARGET else 'staging'}.")
            else:
                grapher_chart(chart_config=config, owid_env=env, sync_key=sync_key)

    if len(place.passages) > 1:
        lines = []
        for passage in place.passages:
            quote = quote_around_link(passage.text or "", passage.link_text, 3 * PASSAGE_LENGTH)
            links = [
                f"[{name}]({url})"
                for name, url in (("production", passage.production_url), ("staging", passage.staging_url))
                if url
            ]
            lines.append(f"- {'Chart under ' if passage.is_embedded else ''}“{quote}” ({', '.join(links)})")
        st.markdown("\n".join(lines))


def _config(
    place: Place, chart: gm.Chart | None, narrative_chart: gm.NarrativeChart | None, session: Session
) -> dict[str, Any] | None:
    """Config of the chart as it is in a place. None if it's a narrative chart that the environment doesn't have."""
    if not place.is_narrative_chart:
        assert chart is not None
        return {**chart.config, "queryStr": f"?{place.view}"} if place.view else chart.config
    if narrative_chart is None:
        return None
    query = text("SELECT config FROM chart_configs WHERE id = :id")
    return json.loads(session.execute(query, {"id": narrative_chart.chartConfigId}).scalar_one())


def _url(
    place: Place, env: OWIDEnv, narrative_chart: gm.NarrativeChart | None, passage_urls: list[str | None]
) -> str | None:
    """Link to edit a narrative chart, or to the article at the first passage about the chart."""
    if place.is_narrative_chart:
        return f"{env.admin_site}/narrative-charts/{narrative_chart.id}/edit" if narrative_chart else None
    return next((url for url in passage_urls if url), None)


def _narrative_charts(session: Session, chart: gm.Chart | None) -> list[gm.NarrativeChart]:
    if chart is None:
        return []
    return gm.NarrativeChart.load_narrative_charts_by_parent_chart_ids(session, {chart.id})


def _is_same(passage: Passage, other: Passage) -> bool:
    return (passage.is_embedded, passage.text, passage.link_text) == (other.is_embedded, other.text, other.link_text)
