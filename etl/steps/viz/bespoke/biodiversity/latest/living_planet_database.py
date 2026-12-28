"""Bespoke viz step writing the JSON files read by the wildlife population explorer.

The explorer shows the populations in the 2026 Living Planet Report, with their cleaned units and locations. The files
use a compact layout: a list of `fields`, lookup lists in `dicts`, and one array per population in `rows`. Fields
named like a `dicts` entry hold an index into it. Rows are sorted by population ID and are in the same order in every
file.

* `living-planet-database.metadata.json`: everything the explorer needs to draw (filters, search, list, map and
  stats), one row per population, plus provenance derived from the garden metadata (see `etl.viz.bespoke`).
  `species` points to a `[scientific name, common name, photo, status]` entry, since many populations share a
  species. The photo is `[photo ID, creator, license]` for an iNaturalist photo, `[photo ID, creator, license,
  "commons", file name]` for a Wikimedia Commons one, or null. The photos are served from owid-public, at
  `bespoke/living-planet-database/images/<photo ID>.webp`. The status is `[IUCN Red List category, assessment year]`,
  such as `["VU", 2018]`, with null for an unknown year, or null for a species with no category. `y1`, each population's last year, lets the explorer draw
  the map's year ranges before the values file arrives.
* `living-planet-database.values.json`: each population's yearly values, as a dense array starting at the
  population's first year (`y0`), with null for years without data.
* `living-planet-database.citations.json`: the shortened source citations, `{"cite": [texts], "rows": [an index per
  row]}`. They are a large part of the data, so they're kept out of the file the explorer needs to draw.
* `living-planet-database.descriptions.json`: a description of each species, from Wikipedia, as
  `{scientific name: [description, article title]}`. Species without a description are left out.
* `living-planet-database.stack-offsets.json`: map offsets that spread out populations sharing an exact position, as
  `{"ids": [...], "east": [...], "north": [...]}`, in units of 100 m. owid-grapher generates it from the published
  metadata file, and this step copies it through unchanged (see the snapshot script for how to regenerate it).
"""

import json
import math
import shutil

import pandas as pd
from owid.datautils.io.json import save_json
from structlog import get_logger

from etl.helpers import PathFinder
from etl.viz.bespoke import add_feed_metadata, build_feed_metadata

paths = PathFinder(__file__)
log = get_logger()

FILE_SLUG = "living-planet-database"
JSON_KWARGS = {"separators": (",", ":"), "ensure_ascii": False}

# Rounding, to keep the files small. Values keep 4 significant digits, as in the explorer's original prep script.
VALUE_SIGNIFICANT_DIGITS = 4
# Two decimals of a degree is about 1 km, more than enough for dots on a world map.
COORDINATE_DECIMALS = 2
# Annual change at the precision the explorer displays.
ANNUAL_CHANGE_DECIMALS = 1

# OWID's country name -> the source's, where OWID's name misleads: 9 of the 10 "Saint Helena" populations are on
# Ascension, Tristan da Cunha, Inaccessible or Gough Island.
COUNTRY_NAMES = {"Saint Helena": "St Helena, Ascension and Tristan da Cunha"}

# Shown in the explorer in place of the snapshot's full origin description.
ORIGIN_DESCRIPTION = (
    "The Living Planet Database, maintained by ZSL and WWF, collects tens of thousands of records of how vertebrate "
    "populations around the world have changed since 1970. Each record follows one population of a species, using "
    "yearly counts or other measures of abundance from scientific studies and monitoring programs."
)

# Fields stored as an index into `dicts`, and the garden column each comes from.
DICT_COLUMNS = {
    "group": "group",
    "country": "country",
    "region": "region",
    "place": "place",
    "detail": "place_detail",
    "units": "units",
    "unote": "units_note",
}
FIELDS = [
    "id",
    "species",
    "group",
    "country",
    "region",
    "place",
    "detail",
    "lat",
    "lon",
    "annual",
    "n",
    "y0",
    "y1",
    "units",
    "unote",
]


def round_significant(value: float) -> float | int:
    """Round to VALUE_SIGNIFICANT_DIGITS significant digits; whole numbers below a million stay exact."""
    if value == int(value) and abs(value) < 1e6:
        return int(value)
    return float(f"{value:.{VALUE_SIGNIFICANT_DIGITS}g}")


def text(value) -> str:
    """Missing text as an empty string, as the explorer expects."""
    return "" if pd.isna(value) else str(value)


def number(value, decimals: int) -> float | None:
    return None if pd.isna(value) else round(float(value), decimals)


def photo(image) -> list | None:
    """A species' photo entry, in the explorer's format."""
    if image is None:
        return None
    if image.source == "commons":
        return [image.image_id, image.author, image.license, "commons", image.commons_file]
    return [int(image.image_id), image.author, image.license]


def red_list_status(status) -> list | None:
    """A species' Red List entry, in the explorer's format."""
    if status is None:
        return None
    return [status.category, None if pd.isna(status.assessment_year) else int(status.assessment_year)]


def build_species(tb: pd.DataFrame, tb_images: pd.DataFrame, tb_status: pd.DataFrame) -> list[list]:
    """One `[scientific name, common name, photo, status]` entry per species, sorted by scientific name."""
    common_names = tb.groupby("binomial", observed=True)["common_name"].first()
    images = {image.binomial: image for image in tb_images.itertuples(index=False)}
    statuses = {status.binomial: status for status in tb_status.itertuples(index=False)}
    return [
        [binomial, text(name), photo(images.get(binomial)), red_list_status(statuses.get(binomial))]
        for binomial, name in sorted(common_names.items())
    ]


def build_metadata(tb: pd.DataFrame, tb_images: pd.DataFrame, tb_status: pd.DataFrame) -> dict:
    tb = tb.assign(country=tb["country"].astype(str).replace(COUNTRY_NAMES))
    dicts: dict[str, list] = {"species": build_species(tb, tb_images, tb_status)}
    for field, column in DICT_COLUMNS.items():
        dicts[field] = sorted(set(tb[column].map(text)))
    lookup = {field: {name: i for i, name in enumerate(names)} for field, names in dicts.items() if field != "species"}
    lookup["species"] = {entry[0]: i for i, entry in enumerate(dicts["species"])}

    rows = []
    for p in tb.itertuples(index=False):
        rows.append(
            [
                int(p.id),
                lookup["species"][p.binomial],
                lookup["group"][text(p.group)],
                lookup["country"][text(p.country)],
                lookup["region"][text(p.region)],
                lookup["place"][text(p.place)],
                lookup["detail"][text(p.place_detail)],
                number(p.latitude, COORDINATE_DECIMALS),
                number(p.longitude, COORDINATE_DECIMALS),
                number(p.annual_change, ANNUAL_CHANGE_DECIMALS),
                int(p.n_years),
                int(p.first_year),
                int(p.last_year),
                lookup["units"][text(p.units)],
                lookup["unote"][text(p.units_note)],
            ]
        )
    return {"fields": FIELDS, "dicts": dicts, "rows": rows}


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


def build_citations(tb: pd.DataFrame) -> dict:
    """The distinct shortened citations, and an index into them per population, in the order of `tb`."""
    citations = tb["citation_short"].map(text)
    texts = sorted(set(citations))
    index = {cite: i for i, cite in enumerate(texts)}
    return {"cite": texts, "rows": [index[cite] for cite in citations]}


def build_descriptions(tb_descriptions: pd.DataFrame) -> dict[str, list[str]]:
    return {
        d.binomial: [d.description, d.wikipedia_title]
        for d in tb_descriptions.sort_values("binomial").itertuples(index=False)
    }


def sanity_check_outputs(
    tb: pd.DataFrame, metadata: dict, values: list[list], citations: dict, descriptions: dict
) -> None:
    n = len(tb)
    assert len(metadata["rows"]) == len(values) == len(citations["rows"]) == n, "Files have different row counts."
    assert all(metadata["dicts"]["place"]), "A population has no place."
    assert set(COUNTRY_NAMES.values()) <= set(metadata["dicts"]["country"]), "A country to rename isn't in the data."
    species_names = {entry[0] for entry in metadata["dicts"]["species"]}
    assert set(descriptions) <= species_names, "A description is for a species not in the explorer."
    field = {name: i for i, name in enumerate(FIELDS)}
    for row, v in zip(metadata["rows"], values):
        assert sum(x is not None for x in v) == row[field["n"]], f"Population {row[0]}: value count doesn't match n."
        assert v[0] is not None and v[-1] is not None, f"Population {row[0]}: series doesn't start and end with data."
        assert row[field["y1"]] == row[field["y0"]] + len(v) - 1, f"Population {row[0]}: y1 doesn't match its values."
    assert all(math.isfinite(x) for v in values for x in v if x is not None), "Non-finite value in the feed."


def check_stack_offsets(path, metadata: dict) -> None:
    """Fail on a malformed offsets file, and warn when it no longer matches the populations' positions.

    A stale file breaks nothing, since the explorer draws populations missing from it at their recorded position, but
    it should then be regenerated from the new metadata.
    """
    offsets = json.loads(path.read_text())
    assert set(offsets) == {"ids", "east", "north"}, f"Unexpected keys in the stack offsets: {sorted(offsets)}."
    ids, east, north = offsets["ids"], offsets["east"], offsets["north"]
    assert len(ids) == len(east) == len(north), "The stack offsets' arrays differ in length."
    assert all(isinstance(x, int) and not isinstance(x, bool) for x in ids + east + north), "Non-integer offset."
    assert all(a < b for a, b in zip(ids, ids[1:])), "The stack offsets' ids aren't unique and ascending."

    # Populations that share a position with another, as the explorer sees the coordinates.
    field = {name: i for i, name in enumerate(FIELDS)}
    positions = pd.Series([(row[field["lat"]], row[field["lon"]]) for row in metadata["rows"]])
    stacked = {row[field["id"]] for row, shared in zip(metadata["rows"], positions.duplicated(keep=False)) if shared}
    if set(ids) != stacked:
        log.warning(
            "stack_offsets.stale",
            hint="regenerate the file from the new metadata (see the snapshot script)",
            not_in_file=len(stacked - set(ids)),
            not_stacked_or_removed=len(set(ids) - stacked),
        )


def run() -> None:
    #
    # Load inputs.
    #
    ds = paths.load_dataset("living_planet_database")
    tb_populations = ds.read("populations")
    tb_values = ds.read("population_values")
    tb_images = ds.read("species_images")
    tb_descriptions = ds.read("species_descriptions")
    tb_status = ds.read("species_status")
    snap_offsets = paths.load_snapshot("living_planet_database_stack_offsets")

    feed_metadata = build_feed_metadata(
        title="Living Planet Database",
        columns={
            "Population abundance": tb_values["value"],
            "Average annual change in population": tb_populations["annual_change"],
            "Units": tb_populations["units"],
            "Species description": tb_descriptions["description"],
            "Species photo": tb_images["image_id"],
            "Red List category": tb_status["category"],
        },
        update_period_days=ds.metadata.update_period_days,
        non_redistributable=ds.metadata.non_redistributable,
    )
    # Show only the database download as the source, i.e. the origin of the yearly values. The cleaned file is the
    # same data product with OWID's processing, and the other origins stay in the garden dataset.
    feed_metadata["origins"] = build_feed_metadata(
        title="Living Planet Database",
        columns={"Population abundance": tb_values["value"]},
        non_redistributable=ds.metadata.non_redistributable,
    )["origins"]
    assert len(feed_metadata["origins"]) == 1, "The yearly values should have only the database download as origin."
    # The explorer shows the description, so it gets a short version of the snapshot's.
    feed_metadata["origins"][0]["description"] = ORIGIN_DESCRIPTION

    #
    # Process data.
    #
    tb = tb_populations.sort_values("id").reset_index(drop=True)
    metadata = build_metadata(tb, tb_images, tb_status)
    values = build_values(tb, tb_values)
    citations = build_citations(tb)
    descriptions = build_descriptions(tb_descriptions)
    sanity_check_outputs(tb, metadata, values, citations, descriptions)
    check_stack_offsets(snap_offsets.path, metadata)

    #
    # Save outputs.
    #
    save_json(
        add_feed_metadata(metadata, feed_metadata), paths.output_dir / f"{FILE_SLUG}.metadata.json", **JSON_KWARGS
    )
    save_json({"v": values}, paths.output_dir / f"{FILE_SLUG}.values.json", **JSON_KWARGS)
    save_json(citations, paths.output_dir / f"{FILE_SLUG}.citations.json", **JSON_KWARGS)
    save_json(descriptions, paths.output_dir / f"{FILE_SLUG}.descriptions.json", **JSON_KWARGS)
    # Copied unchanged: the offsets are generated outside the ETL.
    shutil.copyfile(snap_offsets.path, paths.output_dir / f"{FILE_SLUG}.stack-offsets.json")
