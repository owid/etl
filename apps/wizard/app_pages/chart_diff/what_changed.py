"""The "What changed" tab of a chart diff: first what someone edited in the chart, then each of its indicators.

An indicator has its data and its metadata. Each change shows production next to staging, with what differs highlighted.
If someone asked for an AI summary (see `ai_summaries.py`), it comes before everything else. The page around it is in
`chart_diff_show.py`, and what counts as a change in `chart_changes.py`.
"""

import html
import json
import math
import re
from collections.abc import Iterable
from dataclasses import replace
from difflib import SequenceMatcher
from typing import Any

import streamlit as st

from apps.wizard.app_pages.chart_diff.ai_summaries import Point, Reference, Summary, known_references
from apps.wizard.app_pages.chart_diff.chart_changes import (
    INDICATOR_DISPLAY,
    PUBLIC_METADATA,
    SOURCE_LABEL,
    ChartComparison,
    Indicator,
    IndicatorComparison,
    IndicatorPair,
    SettingChange,
)
from apps.wizard.app_pages.chart_diff.data_changes import DataChange
from apps.wizard.app_pages.chart_diff.utils import SOURCE, TARGET
from apps.wizard.app_pages.metadata_diff.core import as_bullets
from apps.wizard.app_pages.metadata_diff.render import pair_bullets
from etl.config import OWIDEnv

# Texts longer than this (in characters) are cut to what's near a change, with this much text around each one
LONG_TEXT = 600
CONTEXT = 120
# Links after each sentence of an AI summary
MAX_REFERENCES = 3
# Metadata that readers see, in the order that it's listed
PUBLIC_LABELS = [*PUBLIC_METADATA.values(), SOURCE_LABEL]
# If the values of more entities than this were revised, only those that changed most are listed at first
MAX_REVISIONS = 5
# If more indicators than this changed, only those that changed most are listed at first
MAX_INDICATORS = 8

CSS = """
<style>
.what-changed { font-size: 0.875rem; }
.what-changed h6 { margin: 1.1rem 0 0.35rem; padding: 0; font-size: 1rem; font-weight: 700; }
.what-changed h6:first-of-type { margin-top: 0.25rem; }
.what-changed h6 .muted { font-weight: 400; font-size: 0.875rem; margin-left: 0.35rem; }
.what-changed p, .what-changed ul, .what-changed li { font-size: inherit; }
.what-changed p { margin: 0 0 0.6rem; }
.what-changed details { margin: 0 0 0.6rem; }
.what-changed summary { cursor: pointer; }
.what-changed details.indicator { margin: 0; border-bottom: 1px solid rgba(128, 128, 128, 0.25); }
.what-changed details.indicator > summary { padding: 0.45rem 0; }
.what-changed details.indicator > div { padding: 0.25rem 0 0.75rem 1.1rem; }
.what-changed .part { margin: 0.9rem 0 0.2rem; font-weight: 600; }
.what-changed table { width: 100%; border-collapse: collapse; font-size: 0.875rem; margin: 0 0 0.9rem; }
.what-changed table.changes { table-layout: fixed; }
.what-changed table.changes th:first-child { width: 20%; }
.what-changed table.versions td:first-child { width: 6rem; }
.what-changed table.versions tr:last-child td { border-bottom: none; }
.what-changed table.revisions { table-layout: fixed; width: 50rem; max-width: 100%; margin: 0; }
.what-changed table.revisions :is(th, td) { width: 14%; }
.what-changed table.revisions :is(th, td):first-child { width: 25%; }
.what-changed table.revisions :is(th, td):is(:nth-child(2), :nth-child(3)) { width: 16.5%; }
.what-changed table.revisions :is(th, td):is(:nth-child(2), :nth-child(n+4)) { text-align: right; font-variant-numeric: tabular-nums; }
.what-changed details.more > summary { padding: 0.35rem 0; }
.what-changed details.more[open] > summary .closed, .what-changed details.more:not([open]) > summary .open { display: none; }
.what-changed code del { text-decoration: line-through; }
.what-changed .date { white-space: nowrap; }
.what-changed th { font-weight: 600; opacity: 0.65; }
.what-changed th, .what-changed td { text-align: left; vertical-align: top; padding: 0.35rem 1.25rem 0.35rem 0;
    border-bottom: 1px solid rgba(128, 128, 128, 0.25); overflow-wrap: anywhere; white-space: pre-line; }
.what-changed pre { margin: 0; white-space: pre-wrap; font-size: 0.8rem; background: none; padding: 0; }
.what-changed ul { margin: 0 0 0 1.1rem; padding: 0; }
.what-changed li { margin: 0 0 0.35rem; }
.what-changed del { background: rgba(224, 49, 49, 0.16); text-decoration: none; border-radius: 2px; }
.what-changed ins { background: rgba(47, 158, 68, 0.2); text-decoration: none; border-radius: 2px; }
.what-changed .muted { opacity: 0.65; }
.what-changed .about { font-size: 0.8rem; opacity: 0.8; margin-left: 0.25rem; }
.what-changed .about > * { display: inline-block; max-width: 16rem; vertical-align: bottom; white-space: nowrap;
    overflow: hidden; text-overflow: ellipsis; }
.what-changed code { overflow-wrap: anywhere; font-size: 0.8rem; background: none; padding: 0; color: inherit; }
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
    n_all = len(comparison.indicators)
    settings = [change for change in comparison.settings if change.group != INDICATOR_DISPLAY]
    display = [c for c in comparison.settings if c.group == INDICATOR_DISPLAY and not c.from_metadata]
    chart = _table("Setting", _rows([*other_changes, *settings]) + _display_rows(display, n_all))
    indicators = [indicator for indicator in comparison.indicators if not indicator.pair.is_unchanged]

    shown = f"<h6>Chart</h6>{chart}" if chart else ""
    if indicators:
        count = f' <span class="muted">{len(indicators)} of {n_all} changed</span>' if len(indicators) < n_all else ""
        shown += f"<h6>Indicator{'s' if n_all > 1 else ''}{count}</h6>{_indicators_html(indicators, n_all)}"
    if not shown:
        shown = "<p>Nothing that makes a difference to the chart. The config diff has all the fields that differ.</p>"
    return f'<div class="what-changed">{shown}</div>'


def _label(change: SettingChange) -> str:
    name = change.label.removeprefix(f"{INDICATOR_DISPLAY} › ")
    return name if name == change.label else f"Indicator {name[:1].lower()}{name[1:]}"


def _indicators_html(indicators: list[IndicatorComparison], n_all: int) -> str:
    """The changes of each indicator, on demand if there are several. What they have in common is listed once."""
    if len(indicators) == 1:
        return f"<p><b>{_title(indicators[0])}</b></p>{_indicator_html(indicators[0])}"

    common = set.intersection(*({_key(change) for change in i.metadata} for i in indicators))
    in_common = [change for change in indicators[0].metadata if _key(change) in common]
    if len(indicators) > MAX_INDICATORS:
        indicators = sorted(indicators, key=_size_of_change, reverse=True)
    rows = []
    for indicator in indicators:
        own = replace(indicator, metadata=[c for c in indicator.metadata if _key(c) not in common])
        rows.append(_on_demand(f"<b>{_title(own)}</b>", _indicator_html(own), "indicator"))
    shown = "".join(rows[:MAX_INDICATORS])
    if common:
        which = "both" if n_all == 2 else f"{'all' if len(indicators) == n_all else 'these'} {len(indicators)}"
        shown += _on_demand(f"<b>The same in {which} indicators</b>", _metadata_html(in_common), "indicator")
    return shown + _on_demand(_count(len(rows) - MAX_INDICATORS, "more indicator"), "".join(rows[MAX_INDICATORS:]))


def _key(change: SettingChange) -> str:
    return json.dumps([change.label, change.old, change.new], default=str)


def _on_demand(title: str, content: str, kind: str = "") -> str:
    return f'<details class="{kind}"><summary>{title}</summary><div>{content}</div></details>' if content else ""


def _count(n: int, noun: str) -> str:
    return f"{n} {noun}{'' if n == 1 else 's'}"


def _size_of_change(comparison: IndicatorComparison) -> float:
    """How much an indicator changed: its largest revision, or more than any if it's another indicator altogether."""
    if not comparison.pair.is_same_indicator:
        return math.inf
    largest = comparison.data.largest if comparison.data is not None else None
    return largest.size if largest is not None else 0


def _title(indicator: IndicatorComparison) -> str:
    pair = indicator.pair
    shown = pair.new or pair.old
    assert shown is not None
    return html.escape(shown.name)


def _indicator_html(indicator: IndicatorComparison) -> str:
    """Which indicator it is, with links to both versions in the admin, and everything that changed in it."""
    pair, data = indicator.pair, indicator.data
    parts = [_path_html(pair)]
    if pair.old is None or pair.new is None:
        parts.insert(0, "Added to the chart" if pair.old is None else "Not in the chart anymore")
    parts += [_admin_link(TARGET, pair.old, "Production")] if pair.old else []
    parts += [_admin_link(SOURCE, pair.new, "Staging")] if pair.new else []
    about = f"<p>{' · '.join(part for part in parts if part)}</p>"
    # The table of revisions starts with the largest one
    values = f"<p>{html.escape(data.describe(with_largest=False))}</p>{_revisions_table(data)}" if data else ""
    return about + _part("Data", values) + _metadata_html(indicator.metadata)


def _metadata_html(changes: list[SettingChange]) -> str:
    """The metadata that changed, starting with what readers see."""
    changes = sorted(changes, key=lambda c: PUBLIC_LABELS.index(c.label) if c.label in PUBLIC_LABELS else math.inf)
    return _part("Metadata", _table("Field", _rows(changes, is_metadata=True)))


def _part(title: str, content: str) -> str:
    return f'<p class="part">{title}</p>{content}' if content else ""


def _path_html(pair: IndicatorPair) -> str:
    """The catalog path of an indicator, with what's different in production crossed out, such as the version."""
    old, new = ((i.catalog_path or "").removeprefix("grapher/") if i else "" for i in (pair.old, pair.new))
    if not old or not new or old == new:
        shown = html.escape(new or old)
    else:
        # The names in both paths, and the separators between them
        parts = list(zip(*(re.split(r"([/#])", path) for path in (old, new))))
        names, separators = parts[::2], parts[1::2]
        has_same_structure = old.count("/") == new.count("/") and all(o == n for o, n in separators)
        if not has_same_structure or 2 * sum(o == n for o, n in names) < len(names):
            parts = [(old, new)]
        shown = "".join(html.escape(n) if o == n else f"{_mark(o, 'old')} {_mark(n, 'new')}" for o, n in parts)
    shown = re.sub(r"\d{4}-\d{2}-\d{2}", r'<span class="date">\g<0></span>', shown)
    return f"<code>{shown}</code>" if shown else ""


def _admin_link(env: OWIDEnv, indicator: Indicator, text: str) -> str:
    return f'<a href="{env.indicator_admin_site(indicator.id)}" target="_blank">{text}</a>'


def _revisions_table(data: DataChange) -> str:
    """The entities with revised values, and the largest revision of each. Only a few are in sight at first."""
    rows = []
    for revision in data.largest_revisions:
        old, new = revision.describe_values()
        cells = (revision.entity, f"{revision.n_revised:,}", data.format_time(revision.year), old, new)
        rows.append("".join(f"<td>{html.escape(cell)}</td>" for cell in (*cells, revision.describe_relative())))
    if not rows:
        return ""
    order = "Compared to the highest value that the entity ever had, which is how much it shows on a chart."
    headers = (
        "Entity",
        "Values revised",
        f'<abbr title="{order}">Largest revision</abbr>',
        "Production",
        "Staging",
        "Change",
    )
    in_sight, more = (
        f'<table class="revisions">{"".join(f"<tr>{row}</tr>" for row in part)}</table>' if part else ""
        for part in ([_cells(headers), *rows[:MAX_REVISIONS]], rows[MAX_REVISIONS:])
    )
    title = f'<span class="closed">Show {len(rows) - MAX_REVISIONS} more</span><span class="open">Show fewer</span>'
    return in_sight + _on_demand(title, more, "more")


def _cells(headers: Iterable[str]) -> str:
    return "".join(f"<th>{header}</th>" for header in headers)


def _table(name: str, rows: list[str]) -> str:
    """Changes in production and staging next to each other. `name` says what each row is."""
    headers = _cells((name, "Production", "Staging"))
    return f'<table class="changes"><tr>{headers}</tr>{"".join(rows)}</table>' if rows else ""


def _rows(changes: list[SettingChange], is_metadata: bool = False) -> list[str]:
    rows = []
    for change in changes:
        # Texts that the chart takes from the metadata of its indicators
        note = "From the metadata" if change.from_metadata else ""
        rows.append(_row(change, note, *(value_html(change, side, is_metadata) for side in ("old", "new"))))
    return rows


def _row(change: SettingChange, note: str, old: str, new: str) -> str:
    note = f'<br><span class="muted">{note}</span>' if note else ""
    return f"<tr><td>{html.escape(_label(change))}{note}</td><td>{old}</td><td>{new}</td></tr>"


def _display_rows(changes: list[SettingChange], n_indicators: int) -> list[str]:
    """How the chart shows its indicators (names, colors...), with a row for each setting."""
    by_setting: dict[str, list[SettingChange]] = {}
    for change in changes:
        by_setting.setdefault(change.label, []).append(change)

    rows = []
    for same_setting in by_setting.values():
        first = same_setting[0]
        if len(same_setting) == 1 and len(first.indicators) in (0, n_indicators):
            rows += _rows([first])
            continue
        old, new = (
            "<br>".join(
                f'<span class="muted">{html.escape(", ".join(change.indicators))}:</span> {value_html(change, side)}'
                for change in same_setting
            )
            for side in ("old", "new")
        )
        rows.append(_row(first, "", old, new))
    return rows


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
    # Compared in the same order for both sides, because it can make a difference
    texts = (value, other) if side == "old" else (other, value)
    old, new = (re.findall(r"\s+|\S+", text) for text in texts)
    blocks: list[tuple[bool, str]] = []
    for operation, i1, i2, j1, j2 in SequenceMatcher(a=old, b=new, autojunk=False).get_opcodes():
        text = "".join(old[i1:i2] if side == "old" else new[j1:j2])
        # The spaces between words that changed are part of the change
        is_changed = operation != "equal" or (text.isspace() and 0 < i1 and i2 < len(old))
        if blocks and blocks[-1][0] == is_changed:
            text = blocks.pop()[1] + text
        blocks.append((is_changed, text))
    parts = []
    for i, (is_changed, text) in enumerate(blocks):
        if is_changed:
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
