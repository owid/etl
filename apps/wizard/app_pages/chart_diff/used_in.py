"""Where a chart is used: narrative charts based on it, and articles that show it or link to it.

An article usually opens the chart in a view of its own: other countries, another period, the map... So does a narrative
chart, which is a copy of the chart with some settings of its own. `st_show_used_in` lists these places, and shows both
versions of the chart as the selected one does.
"""

import json
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import unquote_plus, urlsplit

import streamlit as st
from sqlalchemy import text
from sqlalchemy.orm import Session

import etl.grapher.model as gm
from apps.wizard.app_pages.chart_diff.chart_diff import ArticleRef, ChartDiff
from apps.wizard.app_pages.chart_diff.citations import (
    ArticleCitations,
    escape_markdown,
    find_all_citations,
    find_articles_with_narrative_charts,
    quote_around_link,
)
from apps.wizard.app_pages.chart_diff.utils import SOURCE, TARGET
from apps.wizard.utils.components import grapher_chart
from etl.config import OWIDEnv

# Beyond this many places, their list scrolls. As high as the charts next to it.
MAX_PLACES = 6
LIST_HEIGHT = 640

# Characters of a passage that the list shows
PASSAGE_LENGTH = 110

# How an article uses a chart. The image of a data insight stays the same when the chart changes.
KINDS = {"embedded": "Embedded", "image": "Static image", "hyperlink": "Linked"}


@dataclass
class Passage:
    """A passage of an article with the chart, or with a link to it."""

    kind: str  # One of KINDS
    # The paragraph with the link. If there's no text of a link, the heading (or paragraph) above.
    text: str | None = None
    link_text: str | None = None
    # Title of the article. Only for narrative charts, because other places are an article already.
    article: str | None = None
    # The article in each environment, scrolled to the passage
    production_url: str | None = None
    staging_url: str | None = None

    def where(self, max_length: int = PASSAGE_LENGTH) -> str:
        """What the passage says, what it is under, or which article it's in. Empty if there's nothing to say."""
        if self.article:
            return f"in “{escape_markdown(self.article)}”"
        if not self.text:
            return ""
        quote = f"“{quote_around_link(self.text, self.link_text, max_length)}”"
        return quote if self.link_text else f"under {quote}"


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
        if not self.passages:
            return "Narrative chart · Not in any article"
        kinds = [name for kind, name in KINDS.items() if any(passage.kind == kind for passage in self.passages)]
        used = " and ".join(kinds).capitalize()
        where = self.passages[0].where()
        if self.is_narrative_chart:
            parts = ["Narrative chart", f"{used} {where}"]
        else:
            parts = [used, f"{self.article_ref.views_daily_pretty} daily views" if self.article_ref else "", where]
        if len(self.passages) > 1:
            parts.append(f"and {len(self.passages) - 1} more")
        return " · ".join(part for part in parts if part)

    def add_passage(self, passage: Passage, is_production: bool, url: str) -> None:
        """Add a passage of an article in one of the environments, unless the other one has it already."""
        key = (passage.kind, passage.text, passage.link_text, passage.article)
        known = next((p for p in self.passages if (p.kind, p.text, p.link_text, p.article) == key), None)
        if known is None:
            self.passages.append(passage)
            known = passage
        if is_production:
            known.production_url = known.production_url or url
        else:
            known.staging_url = known.staging_url or url


def article_places(
    production: list[ArticleCitations], staging: list[ArticleCitations], article_refs: list[ArticleRef]
) -> list[Place]:
    """Articles that show a chart or link to it, once for each view of the chart, the most read ones first."""
    refs = {_path(ref.url): ref for ref in article_refs}
    places: dict[tuple[str, str], Place] = {}
    for is_production, articles in ((True, production), (False, staging)):
        for article in articles:
            path = _path(article.url)
            for citation in article.citations:
                view = urlsplit(citation.chart_url).query
                place = places.setdefault(
                    (path, view), Place(article.title or article.slug, view, article_ref=refs.get(path))
                )
                passage = Passage(citation.type, citation.surrounding_text, citation.link_text)
                place.add_passage(passage, is_production, citation.fragment_url)
    return sorted(
        places.values(), key=lambda place: place.article_ref.views_daily if place.article_ref else 0, reverse=True
    )


def narrative_chart_places(production: list[gm.NarrativeChart], staging: list[gm.NarrativeChart]) -> list[Place]:
    """Narrative charts of either environment. The id of their config is what identifies them in both."""
    places = {chart.chartConfigId: Place(chart.name, staging_chart=chart) for chart in staging}
    for chart in production:
        places.setdefault(chart.chartConfigId, Place(chart.name)).production_chart = chart
    return sorted(places.values(), key=lambda place: place.name)


def add_articles_with_narrative_charts(places: list[Place], session: Session, env: OWIDEnv) -> None:
    """Add the articles of an environment to the narrative charts that they show."""
    by_name = {}
    for place in places:
        chart = place.production_chart if env is TARGET else place.staging_chart
        if chart is not None:
            by_name[chart.name] = place
    for name, article in find_articles_with_narrative_charts(session, list(by_name), env.site):
        kind = "image" if article.post_type == "data-insight" else "embedded"
        by_name[name].add_passage(Passage(kind, article=article.title or article.slug), env is TARGET, article.url)


def st_show_used_in(diff: ChartDiff, source_session: Session, target_session: Session, sync_key: str | None) -> None:
    """List the places that use a chart, and compare both versions of the chart as the selected place shows it."""
    with st.spinner("Looking for the places that use this chart..."):
        places = narrative_chart_places(
            _narrative_charts(target_session, diff.target_chart), _narrative_charts(source_session, diff.source_chart)
        )
        num_narrative_charts = len(places)
        add_articles_with_narrative_charts(places, target_session, TARGET)
        add_articles_with_narrative_charts(places, source_session, SOURCE)
        production = find_all_citations(target_session, diff.slug, TARGET.site)
        staging = find_all_citations(source_session, diff.slug, SOURCE.site)
        places += article_places(production, staging, diff.article_refs)
    if not places:
        st.caption("No articles or narrative charts use this chart.")
        return

    urls = [passage.production_url or passage.staging_url for place in places for passage in place.passages]
    num_articles = len({_path(url) for url in urls if url})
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

    if len(place.passages) > 1 or place.is_narrative_chart:
        lines = []
        for passage in place.passages:
            links = [
                f"[{name}]({url})"
                for name, url in (("production", passage.production_url), ("staging", passage.staging_url))
                if url
            ]
            kind = "" if passage.link_text else KINDS[passage.kind]
            lines.append(f"- {kind} {passage.where(3 * PASSAGE_LENGTH)} ({', '.join(links)})")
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


def _path(url: str) -> str:
    """Address of an article without the site, which is the same in both environments."""
    return urlsplit(url).path.rstrip("/")
