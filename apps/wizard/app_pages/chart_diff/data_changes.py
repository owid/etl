"""Summarize how an indicator's data changed between production and staging.

No Streamlit here. `summarize_data_change` compares the data points of two versions of an indicator
(as served by the indicator data API: parallel `years`, `entities` and `values` lists) and
`DataChange.describe` turns the comparison into one line, e.g.

    Years 1800–2018 → 1800–2019 · Entities 212 → 214 (+Kosovo, +Taiwan) · 1 of 9,860 values revised,
    largest −12% (Norway 2015) · 212 new values
"""

import math
from dataclasses import dataclass, field
from typing import Any

# Values closer than this (relative) count as equal, to ignore float noise from serialization.
REL_TOLERANCE = 1e-9

# Entities named individually when they are added or removed; beyond that, only counted.
MAX_NAMED_ENTITIES = 5


@dataclass
class Revision:
    entity: str
    year: int
    old: Any
    new: Any

    @property
    def relative(self) -> float | None:
        """Relative change, or None where it is undefined (non-numeric values, or an old value of 0)."""
        if _is_number(self.old) and _is_number(self.new) and self.old != 0:
            return (self.new - self.old) / abs(self.old)
        return None


@dataclass
class DataChange:
    years_old: tuple[int, int] | None
    years_new: tuple[int, int] | None
    n_entities_old: int
    n_entities_new: int
    entities_added: list[str] = field(default_factory=list)
    entities_removed: list[str] = field(default_factory=list)
    # Data points in both versions, and how many of them have a different value.
    n_common: int = 0
    n_revised: int = 0
    # Data points only in the new version, and only in the old one.
    n_added: int = 0
    n_removed: int = 0
    # The revision with the largest relative change (or any revision, if none has one).
    largest: Revision | None = None

    @property
    def has_changes(self) -> bool:
        return bool(self.n_revised or self.n_added or self.n_removed)

    def describe(self) -> str:
        """One line in markdown, listing only what changed."""
        if not self.has_changes:
            return "Same values as in production."
        parts = []
        if self.years_old != self.years_new:
            parts.append(f"Years {_span(self.years_old)} → {_span(self.years_new)}")
        if self.entities_added or self.entities_removed:
            names = [f"+{e}" for e in self.entities_added[:MAX_NAMED_ENTITIES]]
            names += [f"−{e}" for e in self.entities_removed[:MAX_NAMED_ENTITIES]]
            more = len(self.entities_added) + len(self.entities_removed) - len(names)
            listed = ", ".join(names) + (f" and {more} more" if more > 0 else "")
            parts.append(f"Entities {self.n_entities_old:,} → {self.n_entities_new:,} ({listed})")
        if self.n_revised:
            revised = f"{self.n_revised:,} of {_values(self.n_common)} revised"
            if self.largest is not None:
                where = f"{self.largest.entity} {self.largest.year}"
                rel = self.largest.relative
                if rel is not None:
                    revised += f", largest {_percent(rel)} ({where})"
                else:
                    revised += f", e.g. {self.largest.old} → {self.largest.new} ({where})"
            parts.append(revised)
        if self.n_added:
            parts.append(f"{_values(self.n_added, 'new ')}")
        if self.n_removed:
            parts.append(f"{_values(self.n_removed)} removed")
        return " · ".join(parts)


def summarize_data_change(
    old: dict[str, list],
    old_entities: dict[int, str],
    new: dict[str, list],
    new_entities: dict[int, str],
) -> DataChange:
    """Compare two versions of an indicator's data points.

    `old` and `new` have parallel `years`, `entities` (ids) and `values` lists; `*_entities` map
    entity ids to names. Entity ids are the same across environments, as are their names.
    """
    points_old = _points(old)
    points_new = _points(new)
    common = points_old.keys() & points_new.keys()

    def name(entity_id: int) -> str:
        return new_entities.get(entity_id) or old_entities.get(entity_id) or str(entity_id)

    revisions = [
        Revision(name(entity), year, points_old[(entity, year)], points_new[(entity, year)])
        for entity, year in sorted(common)
        if not _equal(points_old[(entity, year)], points_new[(entity, year)])
    ]
    with_relative = [r for r in revisions if r.relative is not None]
    largest = max(with_relative, key=lambda r: abs(r.relative or 0)) if with_relative else next(iter(revisions), None)

    entities_old = set(old.get("entities", []))
    entities_new = set(new.get("entities", []))
    return DataChange(
        years_old=_year_span(old),
        years_new=_year_span(new),
        n_entities_old=len(entities_old),
        n_entities_new=len(entities_new),
        entities_added=sorted(name(e) for e in entities_new - entities_old),
        entities_removed=sorted(name(e) for e in entities_old - entities_new),
        n_common=len(common),
        n_revised=len(revisions),
        n_added=len(points_new.keys() - points_old.keys()),
        n_removed=len(points_old.keys() - points_new.keys()),
        largest=largest,
    )


def _points(data: dict[str, list]) -> dict[tuple[int, int], Any]:
    return {(e, y): v for y, e, v in zip(data.get("years", []), data.get("entities", []), data.get("values", []))}


def _year_span(data: dict[str, list]) -> tuple[int, int] | None:
    years = data.get("years", [])
    return (min(years), max(years)) if years else None


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _equal(a: Any, b: Any) -> bool:
    if _is_number(a) and _is_number(b):
        return math.isclose(a, b, rel_tol=REL_TOLERANCE)
    return a == b


def _values(n: int, prefix: str = "") -> str:
    return f"{n:,} {prefix}value{'' if n == 1 else 's'}"


def _span(years: tuple[int, int] | None) -> str:
    if years is None:
        return "none"
    first, last = years
    return str(first) if first == last else f"{first}–{last}"


def _percent(rel: float) -> str:
    pct = rel * 100
    sign = "+" if pct > 0 else "−"
    if abs(pct) < 0.01:
        return f"{sign}<0.01%"
    digits = 0 if abs(pct) >= 10 else 1 if abs(pct) >= 1 else 2
    return f"{sign}{abs(pct):.{digits}f}%"
