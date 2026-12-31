"""Summarize how an indicator's data changed between production and staging.

No Streamlit here. `summarize_data_change` compares the data points of two versions of an indicator
(as served by the indicator data API: parallel `years`, `entities` and `values` lists) and
`DataChange.describe` turns the comparison into one line, e.g.

    Years 1800–2018 → 1800–2019 · Entities 212 → 214 (+Kosovo, +Taiwan) · 1 of 9,860 values revised,
    largest in Norway 2015: 4.1 → 3.6 (−12%) · 212 new values

Revisions are ranked by their size on a chart: the change divided by the largest value that the entity ever had. The
relative change is misleading for that, because it's huge wherever a value was close to zero.
"""

import math
from dataclasses import dataclass, field
from typing import Any

import numpy as np
import pandas as pd

# Values closer than this (relative) count as equal, to ignore float noise from serialization.
REL_TOLERANCE = 1e-9

# Entities named individually when they are added or removed; beyond that, only counted.
MAX_NAMED_ENTITIES = 5

# Revisions smaller than this share of the entity's largest value hardly move a line on a chart.
TINY_REVISION = 0.01

# How far the difference between two rounded values may be from the real one, as a share of it.
MAX_ROUNDING = 0.1

# Intervals whose points are stored as days since a date, instead of years (as in `etl.grapher.helpers`).
SUB_YEARLY_INTERVALS = {"day", "week", "month", "quarter"}

# First day of daily data that doesn't say which one it is (`EPOCH_DATE` in Grapher).
DEFAULT_ZERO_DAY = "2020-01-21"

# A year, or a date for data with points shorter than a year.
Time = int | pd.Timestamp


@dataclass
class Revision:
    entity: str
    year: Time
    old: Any
    new: Any
    # Change divided by the largest value of the entity. 1 for values that aren't numbers.
    size: float = 1.0
    # How many values of the entity were revised, including this one.
    n_revised: int = 1
    # Smallest and largest value of the entity in any year of both versions. None if they aren't numbers.
    value_range: tuple[float, float] | None = None

    @property
    def relative(self) -> float | None:
        """Relative change, or None where it is undefined (non-numeric values, or an old value of 0)."""
        if _is_number(self.old) and _is_number(self.new) and self.old != 0:
            return (self.new - self.old) / abs(self.old)
        return None

    def describe_values(self) -> tuple[str, str]:
        """Old and new value, with as many digits as it takes to see how much they differ."""
        old, new = format_value(self.old), format_value(self.new)
        if not (_is_number(self.old) and _is_number(self.new)):
            return old, new
        change = self.new - self.old
        for digits in range(3, 16):
            old, new = format_value(self.old, digits), format_value(self.new, digits)
            shown = float(new.replace(",", "")) - float(old.replace(",", ""))
            if abs(shown - change) <= MAX_ROUNDING * abs(change):
                break
        return old, new

    def describe_relative(self) -> str:
        """Relative change, e.g. "+12%" or, if it's more than tenfold, "×14". Empty where it's undefined."""
        rel = self.relative
        if rel is None or rel <= -10:
            return ""
        return _percent(rel) if rel < 10 else f"×{format_value(self.new / self.old)}" if self.old > 0 else ""


@dataclass
class DataChange:
    years_old: tuple[Time, Time] | None
    years_new: tuple[Time, Time] | None
    n_entities_old: int
    n_entities_new: int
    entities_added: list[str] = field(default_factory=list)
    entities_removed: list[str] = field(default_factory=list)
    # Data points in both versions, how many of them have a different value, and how many of those aren't tiny revisions.
    n_common: int = 0
    n_revised: int = 0
    n_revised_notably: int = 0
    # Data points only in the new version, and only in the old one.
    n_added: int = 0
    n_removed: int = 0
    # Of the removed ones, those of entities that still have other data.
    n_removed_in_kept_entities: int = 0
    # The largest revision of each entity that has any, largest first.
    largest_revisions: list[Revision] = field(default_factory=list)
    # Entities with values before or after the years (or dates) of the old version.
    entities_in_new_years: list[str] = field(default_factory=list)
    # What a point in time stands for: "year", "month", "day"...
    time_interval: str = "year"

    @property
    def has_changes(self) -> bool:
        return bool(self.n_revised or self.n_added or self.n_removed)

    @property
    def largest(self) -> Revision | None:
        return self.largest_revisions[0] if self.largest_revisions else None

    @property
    def has_new_years(self) -> bool:
        """Whether the new version covers years (or dates) before or after those of the old one."""
        if self.years_old is None or self.years_new is None:
            return False
        return bool(self.years_new[0] < self.years_old[0] or self.years_new[1] > self.years_old[1])  # ty: ignore

    def describe(self, with_largest: bool = True) -> str:
        """One line that lists only what changed, with an example of the largest revision unless told otherwise."""
        if not self.has_changes:
            return "Same values as in production."
        parts = []
        if self.years_old != self.years_new:
            label = "Years" if self.time_interval == "year" else "Dates"
            parts.append(f"{label} {self._span(self.years_old)} → {self._span(self.years_new)}")
        if self.entities_added or self.entities_removed:
            names = [f"+{e}" for e in self.entities_added[:MAX_NAMED_ENTITIES]]
            names += [f"−{e}" for e in self.entities_removed[:MAX_NAMED_ENTITIES]]
            more = len(self.entities_added) + len(self.entities_removed) - len(names)
            listed = ", ".join(names) + (f" and {more} more" if more > 0 else "")
            parts.append(f"Entities {self.n_entities_old:,} → {self.n_entities_new:,} ({listed})")
        if self.n_revised:
            revised = f"{self.n_revised:,} of {_values(self.n_common)} revised"
            if self.largest is not None and with_largest:
                old, new = self.largest.describe_values()
                relative = self.largest.describe_relative()
                revised += f", largest in {self.largest.entity} {self.format_time(self.largest.year)}: {old} → {new}"
                revised += f" ({relative})" if relative else ""
            parts.append(revised)
        if self.n_added:
            parts.append(f"{_values(self.n_added, 'new ')}")
        if self.n_removed:
            parts.append(f"{_values(self.n_removed)} removed")
        return " · ".join(parts)

    def format_time(self, time: Time) -> str:
        """Readable point in time, e.g. "2015", "Mar 2015" or "2015-03-01"."""
        if not isinstance(time, pd.Timestamp):
            return str(time)
        if self.time_interval == "month":
            return time.strftime("%b %Y")
        if self.time_interval == "quarter":
            return f"Q{time.quarter} {time.year}"
        return time.strftime("%Y-%m-%d")

    def _span(self, years: tuple[Time, Time] | None) -> str:
        if years is None:
            return "none"
        first, last = (self.format_time(t) for t in years)
        if first == last:
            return first
        return f"{first}–{last}" if self.time_interval == "year" else f"{first} to {last}"


def summarize_data_change(
    old: dict[str, list], old_metadata: dict[str, Any], new: dict[str, list], new_metadata: dict[str, Any]
) -> DataChange:
    """Compare two versions of an indicator's data points.

    `old` and `new` have parallel `years`, `entities` (ids) and `values` lists. The metadata of each version (also as
    served by the indicator API) has the entity names, and tells whether `years` are years or days since a date.
    """
    points_old, points_new = _points(old, old_metadata), _points(new, new_metadata)
    if points_old["time"].dtype != points_new["time"].dtype:
        # One version is yearly and the other isn't, so they have no points in common
        points_old["time"], points_new["time"] = points_old["time"].astype(str), points_new["time"].astype(str)
    points = points_old.merge(points_new, on=["entity", "time"], how="outer", suffixes=("_old", "_new"), indicator="in")

    common = points[points["in"] == "both"]
    common = common.assign(size=_revision_sizes(common, points_old, points_new))
    revised = common[common["size"] > 0]
    by_entity = revised.groupby("entity")["size"]
    largest = revised.assign(n=by_entity.transform("size")).loc[by_entity.idxmax()].sort_values("size", ascending=False)
    ranges = _value_ranges(pd.concat([points_old, points_new]), list(largest["entity"]))

    entities_old, entities_new = set(points_old["entity"]), set(points_new["entity"])
    removed = points[points["in"] == "left_only"]
    is_new_year = (points_new["time"] < points_old["time"].min()) | (points_new["time"] > points_old["time"].max())
    return DataChange(
        years_old=_year_span(points_old),
        years_new=_year_span(points_new),
        n_entities_old=len(entities_old),
        n_entities_new=len(entities_new),
        entities_added=sorted(entities_new - entities_old),
        entities_removed=sorted(entities_old - entities_new),
        n_common=len(common),
        n_revised=len(revised),
        n_revised_notably=int((revised["size"] >= TINY_REVISION).sum()),
        n_added=int((points["in"] == "right_only").sum()),
        n_removed=len(removed),
        n_removed_in_kept_entities=int(removed["entity"].isin(entities_new).sum()),
        largest_revisions=[
            Revision(
                r.entity,  # ty: ignore
                _as_time(r.time),
                _as_value(r.value_old),
                _as_value(r.value_new),
                float(r.size),  # ty: ignore
                int(r.n),  # ty: ignore
                ranges.get(r.entity),  # ty: ignore
            )
            for r in largest[["entity", "time", "value_old", "value_new", "size", "n"]].itertuples(name="Row")
        ],
        entities_in_new_years=sorted(set(points_new.loc[is_new_year, "entity"])),
        time_interval=_time_interval(new_metadata),
    )


def format_value(value: Any, digits: int = 3) -> str:
    """A value with thousands separators and a number of significant digits (whole numbers keep theirs)."""
    if not _is_number(value) or not math.isfinite(value):
        return str(value)
    decimals = 0 if value == 0 else max(0, digits - 1 - math.floor(math.log10(abs(value))))
    text = f"{value:,.{min(decimals, 15)}f}"
    return text.rstrip("0").rstrip(".") if "." in text else text


def _points(data: dict[str, list], metadata: dict[str, Any]) -> pd.DataFrame:
    """Data points as a table with the entity's name, a year or a date, and the value."""
    entities = metadata.get("dimensions", {}).get("entities", {}).get("values", [])
    names = {e["id"]: e["name"] for e in entities}
    points = pd.DataFrame(
        {
            "entity": pd.Series([names.get(e, str(e)) for e in data.get("entities", [])], dtype=object),
            "time": pd.Series(data.get("years", []), dtype="int64"),
            "value": pd.Series(data.get("values", []), dtype=object),
        }
    )
    if _time_interval(metadata) != "year":
        zero_day = pd.Timestamp((metadata.get("display") or {}).get("zeroDay") or DEFAULT_ZERO_DAY)
        points["time"] = zero_day + pd.to_timedelta(points["time"], unit="D")
    return points


def _time_interval(metadata: dict[str, Any]) -> str:
    display = metadata.get("display") or {}
    interval = display.get("timeInterval") or ("day" if display.get("yearIsDay") else "year")
    return interval if interval in SUB_YEARLY_INTERVALS else "year"


def _revision_sizes(common: pd.DataFrame, points_old: pd.DataFrame, points_new: pd.DataFrame) -> pd.Series:
    """How large the change of each point is, relative to the largest value of its entity. 0 if there's no change."""
    old, new = common["value_old"], common["value_new"]
    old_number, new_number = pd.to_numeric(old, errors="coerce"), pd.to_numeric(new, errors="coerce")
    are_numbers = old_number.notna() & new_number.notna()

    values = pd.concat([points_old, points_new])
    values["value"] = pd.to_numeric(values["value"], errors="coerce").abs()
    largest_value = common["entity"].map(values.groupby("entity")["value"].max())

    is_same_number = np.isclose(old_number, new_number, rtol=REL_TOLERANCE, atol=0)
    size = ((new_number - old_number).abs() / largest_value).where(~is_same_number, 0.0)
    size_other = ((old != new) & ~(old.isna() & new.isna())).astype(float)
    return size.where(are_numbers, size_other)


def _value_ranges(points: pd.DataFrame, entities: list[str]) -> dict[str, tuple[float, float]]:
    """Smallest and largest value of some entities, for those with numbers."""
    points = points[points["entity"].isin(entities)]
    points = points.assign(value=pd.to_numeric(points["value"], errors="coerce")).dropna(subset="value")
    ranges = points.groupby("entity")["value"].agg(["min", "max"])
    return {str(entity): (float(low), float(high)) for entity, low, high in ranges.itertuples()}


def _year_span(points: pd.DataFrame) -> tuple[Time, Time] | None:
    if points.empty:
        return None
    return _as_time(points["time"].min()), _as_time(points["time"].max())


def _as_time(time: Any) -> Time:
    return time if isinstance(time, (pd.Timestamp, str)) else int(time)  # ty: ignore


def _as_value(value: Any) -> Any:
    return value.item() if isinstance(value, np.generic) else value


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _values(n: int, prefix: str = "") -> str:
    return f"{n:,} {prefix}value{'' if n == 1 else 's'}"


def _percent(rel: float) -> str:
    pct = rel * 100
    sign = "+" if pct > 0 else "−"
    if abs(pct) < 0.01:
        return f"{sign}<0.01%"
    digits = 0 if abs(pct) >= 10 else 1 if abs(pct) >= 1 else 2
    return f"{sign}{abs(pct):.{digits}f}%"
