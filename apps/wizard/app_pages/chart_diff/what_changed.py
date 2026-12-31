"""The "What changed" tab of a chart diff: its indicators and their data, its settings, and its texts.

Each change shows production next to staging, with what differs highlighted. If someone asked for an AI summary (see
`ai_summaries.py`), it comes first. The page around it is in `chart_diff_show.py`, and what counts as a change in
`chart_changes.py`.
"""

import html
import json
import math
import re
from collections import Counter
from difflib import SequenceMatcher
from typing import Any

import streamlit as st

from apps.wizard.app_pages.chart_diff.ai_summaries import Point, Reference, Summary, known_references
from apps.wizard.app_pages.chart_diff.chart_changes import (
    ChartComparison,
    Indicator,
    IndicatorComparison,
    SettingChange,
    describe_indicators,
    group_metadata_changes,
)
from apps.wizard.app_pages.chart_diff.data_changes import MAX_REVISIONS
from apps.wizard.app_pages.chart_diff.utils import SOURCE, TARGET
from apps.wizard.app_pages.metadata_diff.core import as_bullets
from apps.wizard.app_pages.metadata_diff.render import pair_bullets
from etl.config import OWIDEnv

# Texts longer than this (in characters) are cut to what's near a change, with this much text around each one
LONG_TEXT = 600
CONTEXT = 120
# Links after each sentence of an AI summary
MAX_REFERENCES = 3
# If more indicators than this changed, only those that changed most are in sight
MAX_INDICATORS = 4
# Changes in sight for the same field. Indicators made from a template often have the same edit in each of them.
MAX_EXAMPLES = 3

CSS = """
<style>
.what-changed { font-size: 0.875rem; }
.what-changed h6 { margin: 1.1rem 0 0.35rem; padding: 0; font-size: 1rem; font-weight: 700; }
.what-changed h6:first-of-type { margin-top: 0.25rem; }
.what-changed p, .what-changed ul, .what-changed li { font-size: inherit; }
.what-changed p { margin: 0 0 0.6rem; }
.what-changed details { margin: 0 0 0.6rem; }
.what-changed table + details { margin-top: 0.6rem; }
.what-changed summary { cursor: pointer; margin: 0 0 0.6rem; }
.what-changed table { width: 100%; border-collapse: collapse; font-size: 0.875rem; }
.what-changed table.changes { table-layout: fixed; }
.what-changed table.changes th:first-child { width: 20%; }
.what-changed table.revisions { width: auto; }
.what-changed table.versions td:first-child { width: 6rem; }
.what-changed table.versions tr:last-child td { border-bottom: none; }
.what-changed th { font-weight: 400; opacity: 0.65; }
.what-changed th, .what-changed td { text-align: left; vertical-align: top; padding: 0.35rem 1.25rem 0.35rem 0;
    border-bottom: 1px solid rgba(128, 128, 128, 0.25); overflow-wrap: anywhere; white-space: pre-line; }
.what-changed td.number, .what-changed th.number { text-align: right; font-variant-numeric: tabular-nums; }
.what-changed pre { margin: 0; white-space: pre-wrap; font-size: 0.8rem; background: none; padding: 0; }
.what-changed ul { margin: 0 0 0 1.1rem; padding: 0; }
.what-changed li { margin: 0 0 0.35rem; }
.what-changed del { background: rgba(224, 49, 49, 0.16); text-decoration: none; border-radius: 2px; }
.what-changed ins { background: rgba(47, 158, 68, 0.2); text-decoration: none; border-radius: 2px; }
.what-changed .muted { opacity: 0.65; }
.what-changed .about { font-size: 0.8rem; opacity: 0.8; margin-left: 0.25rem; }
.what-changed .about > * { display: inline-block; max-width: 16rem; vertical-align: bottom; white-space: nowrap;
    overflow: hidden; text-overflow: ellipsis; }
.what-changed code { font-size: 0.8rem; background: none; padding: 0; color: inherit; }
.what-changed .swatch { display: inline-block; width: 0.8em; height: 0.8em; margin-right: 0.35em;
    border: 1px solid rgba(128, 128, 128, 0.5); border-radius: 2px; vertical-align: -0.08em; }
</style>
"""


def st_show_what_changed(comparison: ChartComparison, other_changes: list[SettingChange]) -> None:
    """Show everything that changed in a chart.

    `other_changes` are those that aren't part of the chart's config, such as its topic tags.
    """
    st.html(CSS + what_changed_html(comparison, other_changes))


def st_show_summary(summary: Summary, references: dict[str, Reference]) -> None:
    """Show the details of an AI summary, each with links to what it's about."""
    st.html(CSS + summary_html(summary, references))


def summary_html(summary: Summary, references: dict[str, Reference]) -> str:
    sections = [("AI summary", summary.details), ("Worth checking", summary.to_check)]
    lists = [
        f"<h6>{title}</h6><ul>{''.join(_point_html(point, references) for point in points)}</ul>"
        for title, points in sections
        if points
    ]
    return f'<div class="what-changed">{"".join(lists)}</div>' if lists else ""


def _point_html(point: Point, references: dict[str, Reference]) -> str:
    known = known_references(point, references)
    shown = [_reference_html(reference) for reference in known[:MAX_REFERENCES]]
    shown += [f"{len(known) - MAX_REFERENCES} more"] if len(known) > MAX_REFERENCES else []
    return f'<li>{html.escape(point.text)} <span class="about">{" · ".join(shown)}</span></li>'


def _reference_html(reference: Reference) -> str:
    label = html.escape(reference.label)
    note = f' title="{html.escape(reference.note)}"' if reference.note else ""
    if reference.url is None:
        return f"<span{note}>{label}</span>"
    return f'<a href="{reference.url}" target="_blank"{note}>{label}</a>'


def what_changed_html(comparison: ChartComparison, other_changes: list[SettingChange]) -> str:
    changed = [indicator for indicator in comparison.indicators if not indicator.pair.is_unchanged]
    several = len(comparison.indicators) > 1
    sections = [
        ("Indicators and data", _indicators_html(changed, several) + _revisions_table(changed, several)),
        (
            "Settings",
            _changes_table(
                "Setting", [(c, describe_indicators(c.indicators)) for c in [*other_changes, *comparison.settings]]
            ),
        ),
        ("Indicator metadata", _changes_table("Field", _metadata_changes(changed, several), is_metadata=True)),
    ]
    shown = "".join(f"<h6>{title}</h6>{content}" for title, content in sections if content)
    if not shown:
        shown = "<p>Nothing that makes a difference to the chart. The config diff has all the fields that differ.</p>"
    return f'<div class="what-changed">{shown}</div>'


def _indicators_html(comparisons: list[IndicatorComparison], several: bool) -> str:
    if len(comparisons) > MAX_INDICATORS:
        comparisons = sorted(comparisons, key=_size_of_change, reverse=True)
    # With a single indicator, the table below starts with the largest revision
    shown = [_indicator_html(comparison, with_largest=several) for comparison in comparisons]
    first, more = shown[:MAX_INDICATORS], shown[MAX_INDICATORS:]
    return "".join(first) + _on_demand(_count(len(more), "more indicator"), "".join(more))


def _on_demand(title: str, content: str) -> str:
    return f"<details><summary>{title}</summary>{content}</details>" if content else ""


def _count(n: int, noun: str) -> str:
    return f"{n} {noun}{'' if n == 1 else 's'}"


def _size_of_change(comparison: IndicatorComparison) -> float:
    """How much an indicator changed: its largest revision, or more than any if it's another indicator altogether."""
    if not comparison.pair.is_same_indicator:
        return math.inf
    largest = comparison.data.largest if comparison.data is not None else None
    return largest.size if largest is not None else 0


def _indicator_html(comparison: IndicatorComparison, with_largest: bool) -> str:
    """An indicator, its version, links to it in the admin, and how its data changed."""
    pair = comparison.pair
    if pair.old is None:
        assert pair.new is not None
        return f"<p>Added {_name(pair.new)} {_admin_link(SOURCE, pair.new, 'Staging')}{_path(pair.new)}</p>"
    if pair.new is None:
        return f"<p>Removed {_name(pair.old)} {_admin_link(TARGET, pair.old, 'Production')}{_path(pair.old)}</p>"

    title = _name(pair.new) if pair.is_same_indicator else f"{_name(pair.old)} replaced by {_name(pair.new)}"
    if pair.old.version != pair.new.version:
        title += f" {pair.old.version or 'No version'} → {pair.new.version or 'no version'}"
    links = f"{_admin_link(TARGET, pair.old, 'Production')} · {_admin_link(SOURCE, pair.new, 'Staging')}"
    data = f"<br>{html.escape(comparison.data.describe(with_largest))}" if comparison.data is not None else ""
    return f"<p>{title} · {links}{_path(pair.new)}{data}</p>"


def _name(indicator: Indicator) -> str:
    return f"<b>{html.escape(indicator.name)}</b>"


def _path(indicator: Indicator) -> str:
    return f'<br><code class="muted">{html.escape(indicator.catalog_path)}</code>' if indicator.catalog_path else ""


def _admin_link(env: OWIDEnv, indicator: Indicator, text: str) -> str:
    return f'<a href="{env.indicator_admin_site(indicator.id)}" target="_blank">{text}</a>'


def _revisions_table(comparisons: list[IndicatorComparison], several: bool) -> str:
    """The largest revisions among all the indicators of the chart."""
    revisions = [
        (revision, comparison)
        for comparison in comparisons
        if comparison.data is not None
        for revision in comparison.data.largest_revisions
    ]
    revisions = sorted(revisions, key=lambda r: r[0].size, reverse=True)[:MAX_REVISIONS]
    if not revisions:
        return ""

    rows = []
    for revision, comparison in revisions:
        assert comparison.data is not None and comparison.pair.new is not None
        old, new = revision.describe_values()
        cells = [html.escape(revision.entity), comparison.data.format_time(revision.year)]
        cells = [f"<td>{cell}</td>" for cell in cells]
        cells += [f'<td class="number">{html.escape(v)}</td>' for v in (old, new, revision.describe_relative())]
        cells += [f"<td>{html.escape(comparison.pair.new.name)}</td>"] if several else []
        rows.append(f"<tr>{''.join(cells)}</tr>")
    is_yearly = all(comparison.data.time_interval == "year" for _, comparison in revisions if comparison.data)
    order = "Largest change compared to the highest value that the country (or other entity) ever had."
    headers = f'<th><abbr title="{order}">Largest revisions</abbr></th><th>{"Year" if is_yearly else "Date"}</th>'
    headers += "".join(f'<th class="number">{name}</th>' for name in ("Production", "Staging", "Change"))
    headers += "<th>Indicator</th>" if several else ""
    return f'<table class="revisions"><tr>{headers}</tr>{"".join(rows)}</table>'


def _metadata_changes(comparisons: list[IndicatorComparison], several: bool) -> list[tuple[SettingChange, str]]:
    """Metadata changes, each with the indicators it's about if the chart has several."""
    return [
        (change, describe_indicators([pair.new.name for pair in pairs if pair.new]) if several else "")
        for change, pairs in group_metadata_changes(comparisons)
    ]


def _changes_table(name: str, changes: list[tuple[SettingChange, str]], is_metadata: bool = False) -> str:
    """Changes next to each other. Each one comes with a text about where it applies, if that needs saying."""
    first, more, seen = [], [], Counter()
    for change, where in changes:
        seen[change.label] += 1
        label = html.escape(change.label) + (f'<br><span class="muted">{html.escape(where)}</span>' if where else "")
        old, new = (value_html(change, side, is_metadata) for side in ("old", "new"))
        row = f"<tr><td>{label}</td><td>{old}</td><td>{new}</td></tr>"
        (first if seen[change.label] <= MAX_EXAMPLES else more).append(row)

    def _table(rows: list[str]) -> str:
        headers = f"<th>{name}</th><th>Production</th><th>Staging</th>"
        return f'<table class="changes"><tr>{headers}</tr>{"".join(rows)}</table>' if rows else ""

    title = f"{_count(len(more), 'more change')} in the same {name.lower()}s"
    return _table(first) + _on_demand(title, _table(more))


def value_html(change: SettingChange, side: str, is_metadata: bool = False) -> str:
    """The value on one side ("old" or "new") of a change, with what differs from the other side highlighted."""
    value, other = (change.old, change.new) if side == "old" else (change.new, change.old)
    if value is None:
        return '<span class="muted">Not set</span>'
    if value in ("", [], {}) or (isinstance(value, list) and all(item == "" for item in value)):
        return '<span class="muted">Empty</span>'

    if is_metadata:
        # Some texts are lists of paragraphs
        value, other = as_bullets(value), as_bullets(other)
        if isinstance(value, list) and all(isinstance(item, str) for item in value):
            return _paragraphs_html(value, other if isinstance(other, list) else [other or ""], side)
    if isinstance(value, list) and not any(isinstance(item, (dict, list)) for item in value):
        others = other if isinstance(other, list) else []
        return ", ".join(_mark(_scalar_text(item), side, is_changed=item not in others) for item in value)
    if isinstance(value, (dict, list)):
        value, other = _json_text(value), _json_text(other)
        return f"<pre>{_diff(value, other, side)}</pre>"
    if isinstance(value, str) and isinstance(other, str):
        return _swatch(value) + _diff(value, other, side)
    return _swatch(value) + _mark(_scalar_text(value), side, is_changed=value != other)


def _json_text(value: Any) -> str:
    """A list or an object as JSON, with an item in each line."""
    if value is None:
        return ""
    if isinstance(value, list):
        return "\n".join(json.dumps(item, ensure_ascii=False) for item in value)
    return json.dumps(value, indent=2, ensure_ascii=False)


def _paragraphs_html(value: list[Any], other: list[Any], side: str) -> str:
    """The paragraphs of a text that aren't the same on the other side."""
    pairs = pair_bullets(value, other) if side == "old" else [(n, o) for o, n in pair_bullets(other, value)]
    items = [_diff(str(mine), str(theirs or ""), side) for mine, theirs in pairs if mine and mine != theirs]
    if not items:
        return '<span class="muted">No other differences</span>'
    return f"<ul>{''.join(f'<li>{item}</li>' for item in items)}</ul>"


def _diff(value: str, other: str, side: str) -> str:
    """A text with the words that aren't on the other side highlighted. Long texts are cut to what's near a change."""
    words, other_words = (re.findall(r"\s+|\S+", text) for text in (value, other))
    blocks = SequenceMatcher(a=words, b=other_words, autojunk=False).get_opcodes()
    parts = []
    for i, (operation, start, end, _, _) in enumerate(blocks):
        text = "".join(words[start:end])
        if operation != "equal":
            parts.append(_mark(text, side) if text else "")
        elif len(value) <= LONG_TEXT:
            parts.append(html.escape(text))
        else:
            parts.append(html.escape(_cut(text, is_after_change=i > 0, is_before_change=i < len(blocks) - 1)))
    return "".join(parts)


def _cut(text: str, is_after_change: bool, is_before_change: bool) -> str:
    """The parts of an unchanged text that are next to a change."""
    if len(text) <= CONTEXT * (is_after_change + is_before_change):
        return text
    start = text[:CONTEXT].rsplit(" ", 1)[0] if is_after_change else ""
    end = text[-CONTEXT:].split(" ", 1)[-1] if is_before_change else ""
    return f"{start} … {end}"


def _mark(text: str, side: str, is_changed: bool = True) -> str:
    tag = "del" if side == "old" else "ins"
    return f"<{tag}>{html.escape(text)}</{tag}>" if is_changed else html.escape(text)


def _scalar_text(value: Any) -> str:
    return {True: "Yes", False: "No"}[value] if isinstance(value, bool) else str(value)


def _swatch(value: Any) -> str:
    """A sample of a color, next to its code."""
    if isinstance(value, str) and re.fullmatch(r"#[0-9a-fA-F]{3,8}", value):
        return f'<span class="swatch" style="background: {value}"></span>'
    return ""
