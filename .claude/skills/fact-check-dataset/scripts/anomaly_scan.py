"""Scan a built garden dataset for internal red flags: the candidates for the online cross-check.

A candidate generator, not a verdict: every row is a value to look at, and most have a legitimate reason (a war, a
pandemic, a currency redenomination). The reviewer discards those with a stated reason each before spending web
calls on the rest.

Flags, per numeric column:
  EMPTY      the column is all missing
  UNIT       the unit is a percentage but the values look like fractions (max <= 1.5) or run past 150
  SIGN       a negative value in a count-like unit
  OUTLIER    a value more than 6 robust z-scores (median/MAD) from its own series, for series of 8+ points
  BREAK      a jump of x10 or more between consecutive non-zero values (the signature of a unit error)
  COVERAGE   the latest period has under 70% of the previous period's countries, per slice of the extra dimensions
  CONSTANT   more than half of a series repeats the previous period's non-zero value (a source forward-fill?)
  WORLD_SUM  in an additive unit, World differs from the sum of countries by more than 5% in the latest year
  TRUNCATED  a column has more OUTLIER or BREAK values than the 20 listed: the count, so a cut list never reads as all

OUTLIER and BREAK list a column's 20 most extreme values (furthest from their series, largest jump), not its first 20
rows: the first rows are the first entities in alphabetical order, whatever their size. A series is one entity and one
value of every extra dimension (sex, age, ...). Tables without a country or a time column get only the EMPTY, UNIT and
SIGN checks. A garden table that the grapher dataset leaves out is not scanned (see `tables_left_out` for how that is
told); `--columns` looks in every table.

    .venv/bin/python .claude/skills/fact-check-dataset/scripts/anomaly_scan.py <namespace>/<version>/<short_name> \
        [--columns a,b] [--entities "France,World"] [--out anomalies.csv]
"""

import argparse
import csv
import json
import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd

PERCENT_WORDS = ("%", "percent", "share")
COUNT_WORDS = ("people", "number", "deaths", "tonnes", "count")
# Units that add up across countries, and the markers that say a unit is a rate after all.
ADDITIVE_WORDS = ("people", "persons", "deaths", "tonnes", "cases", "births", "number", "count")
RATE_MARKERS = ("per ", "/", "%", "percent", "share", "rate", "ratio", "index", "average", "mean", "median")
MAX_ROWS_PER_FLAG = 20
MAX_CONSTANT_SERIES = 10
MIN_POINTS_FOR_OUTLIERS = 8
MAX_DIMENSION_VALUES = 200


def scan_table(
    tb: pd.DataFrame,
    table_name: str,
    units: dict[str, str],
    countries: set[str] | None = None,
    dims: list[str] | None = None,
) -> list[dict]:
    """Flags for one table. `tb` has its keys as regular columns; `units` maps a column to its unit.

    `dims` are the extra dimensions (sex, age, ...) that, with the entity, identify a series: the table's primary
    key without country and time. When it is not given they are inferred (see `infer_dims`).
    """
    findings: list[dict] = []

    def add(column: str, kind: str, detail: str, period="") -> None:
        findings.append({"table": table_name, "column": column, "kind": kind, "period": period, "detail": detail})

    def cut(column: str, kind: str, total: int, which: str) -> None:
        if total > MAX_ROWS_PER_FLAG:
            detail = (
                f"{kind}: {total - MAX_ROWS_PER_FLAG:,} more values than the {MAX_ROWS_PER_FLAG} listed (the {which})"
            )
            add(column, "TRUNCATED", f"{detail}; `--columns {column}` with `--entities` narrows it down")

    year_col = "year" if "year" in tb.columns else ("date" if "date" in tb.columns else None)
    has_country = "country" in tb.columns
    keys = (["country"] if has_country else []) + ([year_col] if year_col else [])
    if dims is None:
        dims = infer_dims(tb, keys)
    dims = [d for d in dims if d in tb.columns and d not in keys]
    values = [c for c in tb.columns if c not in keys and c not in dims and _is_value(tb[c])]
    series_keys = (["country"] if has_country else []) + dims

    for column in values:
        unit = (units.get(column) or "").lower()
        s = tb[keys + dims + [column]].dropna(subset=[column])
        if s.empty:
            add(column, "EMPTY", "all-NaN column")
            continue
        largest, smallest = s[column].max(), s[column].min()
        if any(word in unit for word in PERCENT_WORDS):
            if largest <= 1.5:
                add(column, "UNIT", f"unit is % but max={largest:.3g}: fraction stored?")
            if largest > 150:
                add(column, "UNIT", f"% column max={largest:.3g}: can it exceed 100?")
        if smallest < 0 and any(word in unit for word in COUNT_WORDS):
            add(column, "SIGN", f"negative min={smallest:.3g} in count-like unit")
        if not has_country or year_col is None:
            continue

        def label(row) -> str:
            extra = "".join(f", {d}={row[d]}" for d in dims)
            return f"{row['country']}{extra} {row[year_col]}"

        groups = s.groupby(series_keys, observed=True)[column]
        median = groups.transform("median")
        deviation = (s[column] - median).abs()
        mad = deviation.groupby([s[k] for k in series_keys], observed=True).transform("median").replace(0, np.nan)
        z = ((s[column] - median) / mad).where(groups.transform("count") >= MIN_POINTS_FOR_OUTLIERS)
        # The furthest from their own series first: the cut then drops the mildest, not the last in the alphabet.
        outliers = s.assign(_rank=z.abs().to_numpy())
        outliers = outliers[outliers["_rank"] > 6].sort_values("_rank", ascending=False, kind="stable")
        for _, row in outliers.head(MAX_ROWS_PER_FLAG).iterrows():
            add(column, "OUTLIER", f"{label(row)}: {row[column]:.4g} (|z|>6)", row[year_col])
        cut(column, "OUTLIER", len(outliers), "furthest from their series")

        ordered = s.sort_values(series_keys + [year_col])
        ordered_groups = ordered.groupby(series_keys, observed=True)[column]
        ratio = ordered_groups.pct_change().add(1).abs()
        with np.errstate(divide="ignore", invalid="ignore"):
            # A jump from or to zero has no ratio: it is not the ×10 signature of a unit error.
            size = np.log10(ratio.replace([0, np.inf], np.nan).astype(float)).abs()
        breaks = ordered.assign(_rank=size.to_numpy())
        breaks = breaks[breaks["_rank"] >= 1].sort_values("_rank", ascending=False, kind="stable")
        for _, row in breaks.head(MAX_ROWS_PER_FLAG).iterrows():
            add(column, "BREAK", f"{label(row)}: ≥×10 jump from the previous period", row[year_col])
        cut(column, "BREAK", len(breaks), "largest jumps")

        # Each slice of the extra dimensions is compared with itself: a slice that drops out of the latest period
        # entirely counts as zero countries there, even when the other slices keep every country.
        periods = sorted(s[year_col].unique())
        if len(periods) > 1:
            latest, previous = periods[-1], periods[-2]
            recent = s[s[year_col].isin([latest, previous])]
            counts = recent.groupby(dims + [year_col], observed=True, dropna=False)["country"].nunique()
            coverage = counts.unstack(year_col) if dims else counts.to_frame().T
            coverage = coverage.reindex(columns=[previous, latest]).fillna(0).astype(int)
            dropped = coverage[coverage[latest] < 0.7 * coverage[previous]]
            for slice_key, row in dropped.head(MAX_ROWS_PER_FLAG).iterrows():
                slice_values = slice_key if isinstance(slice_key, tuple) else (slice_key,)
                where = "".join(f"{d}={v}, " for d, v in zip(dims, slice_values))
                detail = f"{where}{latest}: {row[latest]} countries vs {row[previous]}"
                add(column, "COVERAGE", detail, latest)

        # Repeated zeroes are normal for sparse counts and do not count as a forward-fill.
        repeats = (ordered[column] == ordered_groups.shift()) & (ordered[column] != 0)
        share = repeats.groupby([ordered[k] for k in series_keys], observed=True).mean()
        for series in share[share > 0.5].index[:MAX_CONSTANT_SERIES]:
            name = ", ".join(map(str, series)) if isinstance(series, tuple) else str(series)
            add(column, "CONSTANT", f"{name}: >50% of series identical to previous period")

        if countries and _is_additive(unit) and (s["country"] == "World").any():
            # Within each dimension slice (sex, age, ...): World against the sum of that slice's countries.
            slices = s.groupby(dims, observed=True) if dims else [((), s)]
            for slice_key, part in slices:
                world_rows = part[part["country"] == "World"]
                if world_rows.empty:
                    continue
                latest = world_rows[year_col].max()
                at_latest = part[part[year_col] == latest]
                members = at_latest["country"].isin(countries)
                if not members.any():
                    continue  # a table of aggregates only (World and regions) has nothing to add up
                world = at_latest.loc[at_latest["country"] == "World", column].iloc[0]
                total = at_latest.loc[members, column].sum()
                if world and abs(world - total) / abs(world) > 0.05:
                    values = slice_key if isinstance(slice_key, tuple) else (slice_key,)
                    where = "".join(f"{d}={v}, " for d, v in zip(dims, values))
                    detail = f"{where}{latest}: World={world:.4g} vs sum of countries={total:.4g}"
                    add(column, "WORLD_SUM", detail, latest)
    return findings


def infer_dims(tb: pd.DataFrame, keys: list[str]) -> list[str]:
    """Extra dimensions of a table whose primary key is not known.

    A wide table has one row per entity and period: its text columns are categorical indicators, not dimensions.
    When rows repeat within an entity and period, the text columns with few distinct values are what tells them
    apart. A text column with many distinct values (a note, a source label) is never a dimension: keying on it
    would cut every series to one point.
    """
    if not keys or not tb.duplicated(keys).any():
        return []
    return [
        c
        for c in tb.columns
        if c not in keys
        and not _is_value(tb[c])
        and tb[c].nunique(dropna=True) <= min(MAX_DIMENSION_VALUES, len(tb) // 2)
    ]


def _is_value(column: pd.Series) -> bool:
    return pd.api.types.is_numeric_dtype(column) and not pd.api.types.is_bool_dtype(column)


def _is_additive(unit: str) -> bool:
    return any(word in unit for word in ADDITIVE_WORDS) and not any(marker in unit for marker in RATE_MARKERS)


def country_names(data_dir: Path) -> set[str] | None:
    """Names of the entities that are countries (not continents or aggregates), or None when regions is not built."""
    from owid.catalog import Dataset

    versions = sorted((data_dir / "garden" / "regions").glob("*/regions"))
    if not versions:
        return None
    regions = Dataset(versions[-1]).read("regions")
    return set(regions.loc[regions["region_type"] == "country", "name"])


def scan_dataset(
    path: Path, columns: set[str] | None = None, entities: set[str] | None = None
) -> tuple[list[dict], list[str]]:
    """Flags for every table of a built dataset, and notes on what could not be judged."""
    from owid.catalog import Dataset

    dataset = Dataset(path)
    countries = country_names(path.parents[3])
    notes = [] if countries else ["WORLD_SUM not judged: the regions dataset is not built locally"]
    findings: list[dict] = []
    judged = 0
    matched: set[str] = set()
    # A requested column is looked for in every table, also in those that reach no chart.
    skipped = [] if columns else tables_left_out(path)
    if skipped:
        notes.append(
            f"{len(skipped)} table(s) not scanned, since the grapher dataset leaves them out (`--columns` scans them): "
            + ", ".join(f"`{name}`" for name in skipped)
        )
    for table_name in dataset.table_names:
        if table_name in skipped:
            continue
        tb = dataset.read(table_name, safe_types=False)
        if tb.index.names != [None]:
            tb = tb.reset_index()
        units = {c: (tb[c].metadata.unit or "") for c in tb.columns}
        # The table's primary key says which columns are dimensions; without one they are inferred.
        meta_file = path / f"{table_name}.meta.json"
        primary_key = json.loads(meta_file.read_text()).get("primary_key") if meta_file.exists() else None
        dims = [k for k in primary_key if k not in ("country", "year", "date")] if primary_key else None
        frame = pd.DataFrame(tb)
        if entities and "country" in frame.columns:
            frame = frame[frame["country"].isin(entities)]
        if columns:
            wanted = {c for c in frame.columns if any(column_matches(name, c) for name in columns)}
            matched |= {name for name in columns if any(column_matches(name, c) for c in wanted)}
            keep = [
                c
                for c in frame.columns
                if c in wanted or c in ("country", "year", "date") or c in (dims or []) or not _is_value(frame[c])
            ]
            frame = frame[keep]
        judged += sum(1 for c in frame.columns if c not in ("year", "date") and _is_value(frame[c]))
        findings += scan_table(frame, table_name, units, countries, dims)
    notes.insert(0, f"{judged} numeric columns judged in {len(dataset.table_names) - len(skipped)} table(s)")
    if columns and columns - matched:
        notes.append(
            "NOT FOUND in this dataset, so not judged: " + ", ".join(f"`{c}`" for c in sorted(columns - matched))
        )
    return findings, notes


def tables_left_out(garden: Path) -> list[str]:
    """The garden tables that the built grapher dataset leaves out; none when that can't be told.

    A missing name alone proves nothing, since a grapher step can rename, split or merge tables. So every table and
    column of the grapher dataset must first be found in the garden table of the same name. A table that the grapher
    step's code names is also kept: it may be published under the name of another garden table.
    """
    from etl import paths

    grapher = garden.parents[3] / "grapher" / Path(*garden.parts[-3:])
    # The whole version folder, so that a package step and a shared module are read too.
    code = "\n".join(
        file.read_text() for file in (paths.STEP_DIR / "data" / "grapher" / Path(*garden.parts[-3:-1])).rglob("*.py")
    )
    if not code or not (grapher / "index.json").exists():
        return []
    in_garden, in_grapher = table_columns(garden), table_columns(grapher)
    for table, columns in in_grapher.items():
        sources = in_garden.get(table, set())
        if any(not any(column_matches(column, source) for source in sources) for column in columns):
            return []
    missing = set(in_garden) - set(in_grapher) if in_grapher else set()
    return sorted(name for name in missing if not re.search(rf"\b{re.escape(name)}\b", code))


def table_columns(dataset: Path) -> dict[str, set[str]]:
    """The columns of each table of a built dataset, without its keys. A table with only keys has an empty set."""
    tables = {}
    for file in dataset.glob("*.meta.json"):
        meta = json.loads(file.read_text())
        tables[file.name.removesuffix(".meta.json")] = set(meta["fields"]) - set(meta.get("primary_key") or [])
    return tables


def column_matches(requested: str, column: str) -> bool:
    """Whether a requested name is this garden column, also when given as a grapher name.

    A grapher column flattens the garden dimensions into its name (`libdem_vdem__estimate_best` is garden
    `libdem_vdem` at `estimate=best`), so a grapher name selects the garden column it starts with.
    """
    return requested == column or requested.startswith(f"{column}__")


def write_csv(findings: list[dict], out: Path) -> None:
    with out.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["table", "column", "kind", "period", "detail"])
        writer.writeheader()
        writer.writerows(findings)


def main() -> None:
    from etl import paths

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("step", help="<namespace>/<version>/<short_name> of the built garden dataset")
    parser.add_argument("--columns", help="comma-separated columns to scan (default: all)")
    parser.add_argument("--entities", help="comma-separated entities to scan (default: all)")
    parser.add_argument("--out", type=Path, help="write the flags to this CSV")
    args = parser.parse_args()
    namespace, version, short_name = args.step.replace("data://", "").strip("/").split("/")[-3:]
    path = paths.DATA_DIR / "garden" / namespace / version / short_name
    if not path.exists():
        sys.exit(f"Not built: {path}. Run `.venv/bin/etlr data://garden/{namespace}/{version}/{short_name}` first.")
    findings, notes = scan_dataset(
        path,
        set(args.columns.split(",")) if args.columns else None,
        set(args.entities.split(",")) if args.entities else None,
    )
    for note in notes:
        print(note)
    for finding in findings:
        print(f"{finding['kind']:9s} {finding['table']}.{finding['column']}: {finding['detail']}")
    if args.out:
        write_csv(findings, args.out)


if __name__ == "__main__":
    main()
