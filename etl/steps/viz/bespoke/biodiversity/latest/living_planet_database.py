"""Bespoke viz step writing the JSON files read by the wildlife population explorer.

The explorer shows the populations in the 2026 Living Planet Report, with their cleaned units and locations. The files
keep the compact layout of the explorer's original `populations_raw.json`: a list of `fields`, lookup
lists in `dicts`, and one array per population in `rows`. Fields named like a `dicts` entry hold an index into it;
`species` points to a `[scientific name, common name]` pair, since many populations share a species.

* `living-planet-database.metadata.json`: everything the explorer needs on load (filters, search, list, map and
  stats), one summary row per population, a label and description for each type of `measure` in `measures`, plus
  provenance derived from the garden metadata (see `etl.viz.bespoke`).
* `living-planet-database.values.json`: each population's yearly values, as a dense array starting at the
  population's first year (`y0`), with null for years without data. Rows are in the same order as the summary rows.
* `living-planet-database.details.<bucket>.json`: units, notes on units and source citations, fetched when a
  population is opened.
  Population `id` is in bucket `id // DETAILS_BUCKET_SIZE`.
"""

import math

import pandas as pd
from owid.datautils.io.json import save_json

from etl.helpers import PathFinder
from etl.viz.bespoke import add_feed_metadata, build_feed_metadata

paths = PathFinder(__file__)

FILE_SLUG = "living-planet-database"
JSON_KWARGS = {"separators": (",", ":"), "ensure_ascii": False}

# Populations per details file. About 40 files, so opening a population fetches a few kB.
DETAILS_BUCKET_SIZE = 1000

# Rounding, to keep the files small. Values keep 4 significant digits, as in the explorer's original prep script.
VALUE_SIGNIFICANT_DIGITS = 4
# Two decimals of a degree is about 1 km, more than enough for dots on a world map.
COORDINATE_DECIMALS = 2
# Trends at the precision the explorer displays: annual change to one decimal, total change as a whole number.
ANNUAL_CHANGE_DECIMALS = 1
TOTAL_CHANGE_DECIMALS = 0

# Summary fields, in order. Fields stored as an index into `dicts` share its name.
DICT_FIELDS = ["group", "order", "family", "country", "region", "system", "loc", "place", "detail", "measure"]
SUMMARY_FIELDS = [
    "id",
    "species",
    "sub",
    "group",
    "order",
    "family",
    "country",
    "region",
    "system",
    "loc",
    "place",
    "detail",
    "measure",
    "lat",
    "lon",
    "native",
    "annual",
    "total",
    "n",
    "y0",
]


def round_significant(value: float) -> float | int:
    """Round to VALUE_SIGNIFICANT_DIGITS significant digits; whole numbers below a million stay exact."""
    if value == int(value) and abs(value) < 1e6:
        return int(value)
    return float(f"{value:.{VALUE_SIGNIFICANT_DIGITS}g}")


def text(value) -> str:
    """Missing text as an empty string, as the explorer expects."""
    return "" if pd.isna(value) else str(value)


def most_used_name(names: pd.Series) -> str:
    """The common name most populations of a species use; the source capitalises it inconsistently."""
    counts = names.map(text).value_counts()
    return min(counts[counts == counts.max()].index)


def number(value, decimals: int) -> float | int | None:
    if pd.isna(value):
        return None
    return round(float(value)) if decimals == 0 else round(float(value), decimals)


def build_summary(tb: pd.DataFrame) -> dict:
    tb = tb.assign(loc=tb["location"].map(text), detail=tb["place_detail"].map(text), measure=tb["measure"].map(text))
    dicts: dict[str, list] = {field: sorted(set(tb[field].dropna().astype(str))) for field in DICT_FIELDS}
    lookup = {field: {name: i for i, name in enumerate(names)} for field, names in dicts.items()}

    common_names = tb.groupby("binomial", observed=True)["common_name"].agg(most_used_name)
    dicts["species"] = [[binomial, name] for binomial, name in sorted(common_names.items())]
    lookup["species"] = {binomial: i for i, (binomial, _) in enumerate(dicts["species"])}

    rows = []
    for p in tb.itertuples(index=False):
        rows.append(
            [
                int(p.id),
                lookup["species"][p.binomial],
                text(p.subspecies),
                lookup["group"][p.group],
                lookup["order"][p.order],
                lookup["family"][p.family],
                lookup["country"][p.country],
                lookup["region"][p.region],
                lookup["system"][p.system],
                lookup["loc"][p.loc],
                lookup["place"][p.place],
                lookup["detail"][p.detail],
                lookup["measure"][p.measure],
                number(p.latitude, COORDINATE_DECIMALS),
                number(p.longitude, COORDINATE_DECIMALS),
                int(p.native),
                number(p.annual_change, ANNUAL_CHANGE_DECIMALS),
                number(p.total_change, TOTAL_CHANGE_DECIMALS),
                int(p.n_years),
                int(p.first_year),
            ]
        )
    return {"fields": SUMMARY_FIELDS, "dicts": dicts, "rows": rows}


def build_values(tb: pd.DataFrame, tb_values: pd.DataFrame) -> list[list]:
    """One dense array of yearly values per population, in the order of `tb`."""
    series = {}
    for pid, group in tb_values.groupby("id", sort=False):
        series[int(pid)] = dict(zip(group["year"].astype(int), group["value"].astype(float)))

    values = []
    for p in tb.itertuples(index=False):
        by_year = series[int(p.id)]
        dense = [by_year.get(year) for year in range(int(p.first_year), int(p.last_year) + 1)]
        values.append([None if v is None else round_significant(v) for v in dense])
    return values


def build_details(tb: pd.DataFrame) -> dict[int, dict]:
    """Units, notes on units and citations, split into buckets of population IDs."""
    buckets: dict[int, dict] = {}
    for p in tb.itertuples(index=False):
        bucket = int(p.id) // DETAILS_BUCKET_SIZE
        buckets.setdefault(bucket, {"fields": ["units", "unote", "cite"], "rows": {}})
        buckets[bucket]["rows"][str(int(p.id))] = [text(p.units), text(p.units_note), text(p.citation)]
    return buckets


def sanity_check_outputs(tb: pd.DataFrame, summary: dict, values: list[list], details: dict[int, dict]) -> None:
    n = len(tb)
    assert len(summary["rows"]) == len(values) == n, "Summary and values have different numbers of populations."
    assert sum(len(b["rows"]) for b in details.values()) == n, "Details don't cover every population exactly once."
    assert all(summary["dicts"]["place"]), "A population has no place."
    i_n = SUMMARY_FIELDS.index("n")
    for row, v in zip(summary["rows"], values):
        assert sum(x is not None for x in v) == row[i_n], f"Population {row[0]}: value count doesn't match n."
        assert v[0] is not None and v[-1] is not None, f"Population {row[0]}: series doesn't start and end with data."
    assert all(math.isfinite(x) for v in values for x in v if x is not None), "Non-finite value in the feed."


def run() -> None:
    #
    # Load inputs.
    #
    ds = paths.load_dataset("living_planet_database")
    tb_populations = ds.read("populations")
    tb_values = ds.read("population_values")
    tb_measures = ds.read("measures")

    metadata = build_feed_metadata(
        title="Living Planet Database",
        columns={
            "Population abundance": tb_values["value"],
            "Average annual change in population": tb_populations["annual_change"],
            "Units": tb_populations["units"],
        },
        update_period_days=ds.metadata.update_period_days,
    )

    #
    # Process data.
    #
    tb = tb_populations.sort_values("id").reset_index(drop=True)
    measures = {m.measure: {"label": m.label, "about": m.about} for m in tb_measures.itertuples(index=False)}
    summary = build_summary(tb)
    values = build_values(tb, tb_values)
    details = build_details(tb)
    sanity_check_outputs(tb, summary, values, details)

    #
    # Save outputs.
    #
    manifest = {
        **summary,
        "measures": measures,
        "valuesFile": f"{FILE_SLUG}.values.json",
        "detailsFile": f"{FILE_SLUG}.details.{{bucket}}.json",
        "detailsBucketSize": DETAILS_BUCKET_SIZE,
    }
    save_json(add_feed_metadata(manifest, metadata), paths.output_dir / f"{FILE_SLUG}.metadata.json", **JSON_KWARGS)
    save_json({"v": values}, paths.output_dir / f"{FILE_SLUG}.values.json", **JSON_KWARGS)
    for bucket, content in details.items():
        save_json(content, paths.output_dir / f"{FILE_SLUG}.details.{bucket}.json", **JSON_KWARGS)
