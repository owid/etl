"""Compare a producer's own group totals with the sum of their members, by value (`checks <short_name> groups`, 5b-bis).

A release can include a year that only some members have reported. The producer's total for it then adds up just those
few, and would be published as a real one. Counting members doesn't show it: half of them can hold a third of the total
or nearly all of it. So each group in the built garden tables is compared with its members in `regions.yml`:

- an indicator is a sum of members when the total equals their sum (within `TOLERANCE`) in at least `MOSTLY` of the
  earlier periods. Shares, averages and per-person figures aren't, and are listed as not compared;
- in the series' own latest period (another indicator can run longer), the members that had a value the period before and have none now, and the share of the
  members' earlier sum they gave. Irregular series lose a member most years, so it is a finding only when that share is
  above `LEAST_SHARE` and above what was missing in each of the `USUAL` periods before. A latest period with members but
  no group total (the step already removed it) is counted, not listed;
- in earlier periods, where the total and the sum differ.

Findings come largest first.

Every combination of the table's other dimensions is compared on its own.
"""

from __future__ import annotations

from dataclasses import dataclass, field

import pandas as pd

TOLERANCE = 0.01
MOSTLY = 0.8
MIN_PERIODS = 3
LEAST_SHARE = 0.01
USUAL = 5
ENTITY = ("country", "entity", "region")
TIME = ("year", "date")


@dataclass
class Result:
    """What the comparison of one table found, one line per finding."""

    latest: list[tuple[float, str]] = field(default_factory=list)  # with its size, to sort by
    earlier: list[tuple[float, str]] = field(default_factory=list)
    without_total: int = 0  # series whose latest period has members but no group total
    agree: int = 0  # indicators (per group and combination) that are sums of the members
    sums: set[str] = field(default_factory=set)
    not_sums: set[str] = field(default_factory=set)
    too_short: set[str] = field(default_factory=set)
    groups: dict[str, int] = field(default_factory=dict)  # group -> members with a row in the table


def groups_of(regions: list[dict], is_producer, names: list[str] | None = None) -> dict[str, list[str]]:
    """Countries by group name: the sets of `regions.yml` the producer defines, plus the groups in `names`. A group made
    of other groups (`Sub-Saharan Africa (FAO)`) gets their countries, as the regions dataset does."""
    by_code = {r["code"]: r for r in regions}

    def countries(code: str, path: tuple[str, ...] = ()) -> list[str]:
        region = by_code.get(code)
        if region is None or code in path:
            return []
        if not region.get("members"):
            return [region["name"]] if "name" in region else []
        return [name for member in region["members"] for name in countries(member, (*path, code))]

    groups = {
        r["name"]: list(dict.fromkeys(countries(r["code"])))
        for r in regions
        if r.get("members") and (is_producer(str(r.get("defined_by", ""))) or r["name"] in (names or []))
    }
    unknown = set(names or []) - set(groups)
    if unknown:
        raise ValueError(f"no group with members in regions.yml named {', '.join(sorted(unknown))}")
    return groups


def compare(frame: pd.DataFrame, groups: dict[str, list[str]], dims: list[str]) -> Result | None:
    """Compare each group in `frame` (a flat table; `dims` are its index columns). None when it has no entity and time
    column."""
    entity = next((c for c in ENTITY if c in dims), None)
    time = next((c for c in TIME if c in dims), None)
    if not entity or not time:
        return None
    others = [d for d in dims if d not in (entity, time)]
    result = Result()
    # A missing dimension isn't equal to itself, so it becomes an empty label before grouping.
    labels = {d: frame[d].astype(object).where(frame[d].notna(), "") for d in others}
    frame = frame.assign(**{entity: frame[entity].astype(str)}, **labels)
    numeric = [c for c in frame.columns if c not in dims and pd.api.types.is_numeric_dtype(frame[c])]
    for group, members in groups.items():
        totals, parts = frame[frame[entity] == group], frame[frame[entity].isin(members)]
        if totals.empty:
            continue
        result.groups[group] = parts[entity].nunique()
        for column in numeric:
            total_rows = totals.dropna(subset=[column])
            if total_rows.empty:
                continue
            part_rows = parts.dropna(subset=[column])
            keys = others or [lambda _: 0]
            parts_by = dict(list(part_rows.groupby(keys, observed=True, dropna=False)))
            for key, rows in total_rows.groupby(keys, observed=True, dropna=False):
                label = " / ".join(str(k) for k in (key if isinstance(key, tuple) else (key,)) if others and k != "")
                name = f"{column}{f' ({label})' if label else ''}, {group}"
                mine = parts_by.get(key)
                series = rows.set_index(time)[column].astype(float)
                if mine is None or not series.index.is_unique:
                    result.not_sums.add(f"{column}, {group}")
                    continue
                values = mine.pivot_table(index=time, columns=entity, values=column, aggfunc="sum", observed=True)
                latest = max(series.index.max(), values.index.max())
                compare_one(result, name, f"{column}, {group}", series, values.astype(float), latest)
    return result


def compare_one(result: Result, name: str, short: str, total: pd.Series, values: pd.DataFrame, latest) -> None:
    both = pd.DataFrame({"total": total, "sum": values.sum(axis=1, min_count=1)}).dropna()
    earlier = both[(both.index < latest) & (both["total"] != 0)]
    if len(earlier) < MIN_PERIODS:
        result.too_short.add(short)
        return
    gap = earlier["sum"] / earlier["total"] - 1
    off = gap[gap.abs() > TOLERANCE]
    if 1 - len(off) / len(gap) < MOSTLY:
        result.not_sums.add(short)
        return
    result.agree += 1
    result.sums.add(short)
    if len(off):
        worst = off.abs().sort_values(ascending=False).index
        line = f"{name}: the members' sum differs from the total in {len(off)} of {len(gap)} earlier periods: "
        result.earlier.append((off.abs().max(), line + ", ".join(f"{period(p)} {off[p]:+.1%}" for p in worst)))

    if latest not in total.index:
        result.without_total += latest in values.index
        return
    periods = [p for p in values.index if p < latest]
    now = values.loc[latest] if latest in values.index else pd.Series(float("nan"), index=values.columns)
    missing, share = missing_members(values.loc[periods[-1]], now)
    window = periods[-USUAL - 1 :]
    usual = [missing_members(values.loc[a], values.loc[b])[1] for a, b in zip(window, window[1:])]
    if share > max([LEAST_SHARE, *usual]):
        previous = values.loc[periods[-1]].dropna()
        result.latest.append(
            (
                share,
                f"{name}: {len(missing)} of {len(previous)} members have no value in {period(latest)}; they gave "
                f"{share:.1%} of the members' sum in {period(periods[-1])} ("
                + ", ".join(f"{m} {v:.1%}" for m, v in missing.items())
                + f"), against at most {max(usual, default=0):.1%} in the {len(usual)} periods before",
            )
        )
    elif latest in both.index and both["total"][latest]:
        difference = both["sum"][latest] / both["total"][latest] - 1
        if abs(difference) > TOLERANCE:
            result.latest.append(
                (
                    abs(difference),
                    f"{name}: the members' sum differs from the total in {period(latest)} by {difference:+.1%}",
                )
            )


def missing_members(before: pd.Series, after: pd.Series) -> tuple[pd.Series, float]:
    """The members with a value before and none after, as shares of the sum before (largest first), and their total."""
    before = before.dropna().abs()
    if not before.sum():
        return before.iloc[:0], 0.0
    gone = before[~before.index.isin(after.dropna().index)].sort_values(ascending=False) / before.sum()
    return gone, float(gone.sum())


def period(value) -> str:
    return str(value.date()) if hasattr(value, "date") else str(value)


def render(results: dict[str, Result], absent: list[str]) -> str:
    lines = ["# The producer's group totals against their members", ""]
    latest, earlier = (
        [f"{table}: {line}" for _, table, line in sorted(((s, t, x) for t, s, x in rows), key=lambda r: (-r[0], r[1:]))]
        for rows in (
            [(t, *f) for t, r in results.items() for f in r.latest],
            [(t, *f) for t, r in results.items() for f in r.earlier],
        )
    )
    agree = sum(r.agree for r in results.values())
    if not any(r.groups for r in results.values()):
        lines.append("**N/A:** none of these groups is in the built garden tables: " + ", ".join(absent) + ".")
        return "\n".join(lines) + "\n"
    found = {g: n for r in results.values() for g, n in r.groups.items()}
    lines.append("Compared: " + "; ".join(f"{g} ({n} members in the data)" for g, n in found.items()) + ".")
    lines.append(
        f"{agree} series are the sum of their members; {len(latest)} have a finding in the latest period and "
        f"{len(earlier)} in earlier ones."
    )
    without = sum(r.without_total for r in results.values())
    if without:
        lines.append(f"In {without} more, the latest period has members and no group total: nothing partial is shown.")
    if not agree:
        lines.append("**Nothing was checked:** no series of these groups is a sum of its members.")
    for title, found_lines in (("Latest period", latest), ("Earlier periods", earlier)):
        if found_lines:
            lines += ["", f"## {title} ({len(found_lines)})", ""] + [f"- {line}" for line in found_lines]
    unchecked = sorted({f"{t}: {s}" for t, r in results.items() for s in r.not_sums - r.sums})
    short = sorted({f"{t}: {s}" for t, r in results.items() for s in r.too_short - r.sums - r.not_sums})
    if unchecked or short or absent:
        lines += ["", "## Not compared", ""]
        lines += [f"- {a}: not in the built garden tables" for a in absent if a not in found]
        lines += [f"- {u}: not a sum of its members (a share, an average or a per-person figure?)" for u in unchecked]
        lines += [f"- {s}: fewer than {MIN_PERIODS} earlier periods" for s in short]
    return "\n".join(lines) + "\n"
