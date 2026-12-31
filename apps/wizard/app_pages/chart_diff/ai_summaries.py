"""Short AI summaries of what changed in a chart, written on request and kept for everyone who reviews it.

No Streamlit here. The model gets the changes that the "What changed" tab lists (see `chart_changes.py`), and not the
charts or their data. Each change has an id, which the model uses to say what a sentence is about, so that all links
come from here. Summaries are stored in the database of the staging server, by what the model got: once a chart changes
again, it has no summary until someone asks for a new one.
"""

import hashlib
import json
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from functools import cached_property
from threading import Lock
from typing import Any, NamedTuple

from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.engine.base import Engine

from apps.wizard.app_pages.chart_diff.chart_changes import (
    ChartComparison,
    Indicator,
    IndicatorComparison,
    SettingChange,
    describe_indicators,
    group_metadata_changes,
)
from apps.wizard.app_pages.chart_diff.chart_diff import ChartDiff
from etl.config import OWIDEnv

MODEL = "claude-opus-5-6"
MODEL_NAME = "Claude Opus 5.6"

SYSTEM = """\
You help colleagues at Our World in Data review an edited chart before it goes live. You get everything that differs \
between the published chart ("production") and the edited one ("staging"). The reviewer has both charts next to each \
other and a table with every change, so say what matters instead of listing it all.

- `headline`: the change that matters most to readers of the chart, in one plain sentence of at most 90 characters. Be \
concrete: name the country, year, number or text.
- `details`: up to 4 other things worth knowing, most important first, one short sentence each. Treat changes that \
belong together as one. Skip what readers won't notice, such as version numbers, and don't repeat the headline. Leave \
it empty if there's nothing to add.
- `to_check`: up to 3 things that look like a mistake in the edited chart, such as an older version of the data than \
before, a text that contradicts the data or another text, a typo, or a unit that doesn't fit. Say what and where. Leave \
out matters of taste. It's empty for most charts.
- `about`: the ids of the changes that a sentence is about.

Write the way you'd tell a colleague: everyday words, active voice, no ids or field names. Say "before" and "now" \
instead of "production" and "staging". Use only facts and numbers from the input: you haven't seen the charts or all \
of the data. Don't say whether to approve the changes."""

# Texts longer than this (in characters) are cut, and so are lists of changes with more items than this
MAX_TEXT = 4000
MAX_CHANGES = 40
# Of the countries with revised values, only this many are listed: those that changed most
MAX_REVISIONS = 5

# Summaries being written at the same time
WORKERS = 4

_TABLE = """
CREATE TABLE IF NOT EXISTS chart_diff_summaries (
    requestHash CHAR(64) NOT NULL PRIMARY KEY,
    chartId INT NOT NULL,
    summary JSON NOT NULL,
    cost DOUBLE,
    createdAt DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
)
"""


class Point(BaseModel):
    text: str
    about: list[str] = Field(default_factory=list)


class Summary(BaseModel):
    headline: str
    details: list[Point]
    to_check: list[Point]


@dataclass(frozen=True)
class Reference:
    """What a sentence is about: an indicator, a setting, or a field of an indicator's metadata."""

    label: str
    url: str | None = None
    # More about it, such as the catalog path of an indicator
    note: str | None = None


@dataclass(frozen=True)
class SummaryRequest:
    """The changes in a chart as the model gets them, and what the ids in them stand for."""

    chart_id: int
    prompt: str
    references: dict[str, Reference] = field(compare=False)

    @cached_property
    def hash(self) -> str:
        return hashlib.sha256("\n".join([MODEL, SYSTEM, self.prompt]).encode()).hexdigest()


class StoredSummary(NamedTuple):
    summary: Summary
    # In USD. None if it's unknown
    cost: float | None


def summary_request(
    diff: ChartDiff, comparison: ChartComparison, other_changes: list[SettingChange], source: OWIDEnv, target: OWIDEnv
) -> SummaryRequest | None:
    """What to ask about a chart, or None if nothing changed in it.

    `other_changes` are those that aren't part of the chart's config, such as its topic tags.
    """
    changed = [indicator for indicator in comparison.indicators if not indicator.pair.is_unchanged]
    settings = [*other_changes, *comparison.settings]
    if not changed and not settings:
        return None

    references: dict[str, Reference] = {}

    def _add(kind: str, reference: Reference) -> str:
        id_ = f"{kind}{sum(key.startswith(kind) for key in references) + 1}"
        references[id_] = reference
        return id_

    indicators = []
    for comparison_ in changed[:MAX_CHANGES]:
        pair = comparison_.pair
        indicator, env = (pair.new, source) if pair.new is not None else (pair.old, target)
        assert indicator is not None
        id_ = _add("i", _indicator_reference(indicator, env))
        indicators.append({"id": id_, **_describe_indicator(comparison_)})
    metadata = []
    for change, pairs in group_metadata_changes(changed)[:MAX_CHANGES]:
        new = [pair.new for pair in pairs if pair.new is not None]
        url = source.indicator_admin_site(new[0].id) if len(new) == 1 else None
        id_ = _add("m", Reference(change.label, url, describe_indicators([indicator.name for indicator in new])))
        metadata.append({"id": id_, "field": change.label, "indicators": [i.name for i in new], **_values(change)})

    config = diff.source_chart.config
    prompt = {
        "chart": {
            "slug": diff.slug,
            **{key: config[key] for key in ("title", "subtitle", "note") if config.get(key)},
            "indicators": [pair.new.name for pair in (i.pair for i in comparison.indicators) if pair.new is not None],
        },
        "changes in settings": [
            {
                "id": _add("s", Reference(change.label, note=describe_indicators(change.indicators) or None)),
                "setting": change.label,
                **({"indicators": change.indicators} if change.indicators else {}),
                **_values(change),
            }
            for change in settings[:MAX_CHANGES]
        ],
        "changes in indicators and their data": indicators,
        "changes in the metadata of indicators": metadata,
    }
    return SummaryRequest(diff.chart_id, json.dumps(prompt, indent=1, ensure_ascii=False, default=str), references)


def _indicator_reference(indicator: Indicator, env: OWIDEnv) -> Reference:
    return Reference(indicator.name, env.indicator_admin_site(indicator.id), indicator.catalog_path)


def _values(change: SettingChange) -> dict[str, Any]:
    return {"production": _cut(change.old), "staging": _cut(change.new)}


def _cut(value: Any) -> Any:
    if isinstance(value, str) and len(value) > MAX_TEXT:
        return f"{value[:MAX_TEXT]}… (cut)"
    return value


def _describe_indicator(comparison: IndicatorComparison) -> dict[str, Any]:
    pair, data = comparison.pair, comparison.data
    described: dict[str, Any] = {"used for": pair.property}
    for side, indicator in (("production", pair.old), ("staging", pair.new)):
        described[side] = f"{indicator.name} ({indicator.catalog_path or 'no catalog path'})" if indicator else None
    if data is None:
        return described
    described["data"] = data.describe(with_largest=False)
    if data.n_revised:
        described["revised by 1% or more of the highest value of the country"] = data.n_revised_notably
        described["largest revisions"] = [
            {
                "country": revision.entity,
                "time": data.format_time(revision.year),
                **dict(zip(("production", "staging"), revision.describe_values())),
                "change": revision.describe_relative(),
            }
            for revision in data.largest_revisions[:MAX_REVISIONS]
        ]
    return described


class Summaries:
    """The summaries of an environment: those in its database, and those being written."""

    def __init__(self, engine: Engine):
        self._engine = engine
        self._executor = ThreadPoolExecutor(max_workers=WORKERS, thread_name_prefix="chart-diff-summary")
        self._futures: dict[str, Future[None]] = {}
        self._lock = Lock()
        with self._engine.begin() as con:
            con.execute(text(_TABLE))

    def get(self, request: SummaryRequest) -> StoredSummary | None:
        """The summary of a chart, if there is one."""
        with self._engine.connect() as con:
            query = text("SELECT summary, cost FROM chart_diff_summaries WHERE requestHash = :hash")
            row = con.execute(query, {"hash": request.hash}).one_or_none()
        return StoredSummary(Summary.model_validate_json(row.summary), row.cost) if row is not None else None

    def write(self, request: SummaryRequest) -> None:
        """Write a summary in the background, in place of the one that there may be."""
        with self._lock:
            if not self.is_running(request):
                self._futures[request.hash] = self._executor.submit(self._write, request)

    def is_running(self, request: SummaryRequest) -> bool:
        future = self._futures.get(request.hash)
        return future is not None and not future.done()

    def error(self, request: SummaryRequest) -> str | None:
        """Why the last attempt to write a summary failed, if it did."""
        future = self._futures.get(request.hash)
        error = future.exception() if future is not None and future.done() else None
        return str(error) if error is not None else None

    def _write(self, request: SummaryRequest) -> None:
        # Imported here: the client takes about a second to load, and only this needs it
        from apps.utils.llms import claude

        summary, cost = claude.ask_for(Summary, MODEL, SYSTEM, request.prompt, effort="medium")
        row = {"hash": request.hash, "chart_id": request.chart_id, "summary": summary.model_dump_json(), "cost": cost}
        query = text(
            "REPLACE INTO chart_diff_summaries (requestHash, chartId, summary, cost) "
            "VALUES (:hash, :chart_id, :summary, :cost)"
        )
        with self._engine.begin() as con:
            con.execute(query, row)


def known_references(point: Point, references: dict[str, Reference]) -> list[Reference]:
    """What a sentence is about, without ids that the model made up."""
    return [references[id_] for id_ in dict.fromkeys(point.about) if id_ in references]
