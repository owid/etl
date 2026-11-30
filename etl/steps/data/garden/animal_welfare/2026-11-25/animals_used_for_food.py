"""Combine the numbers of animals killed for food, and of live animals, into one table.

The animal welfare multidims build their views from this table, so every indicator shares the same dimensions: metric
(animals killed where they are killed, animals killed for each country's consumption, or live animals), animal, per
capita, and estimate (only fish and crustaceans are estimated as a range).

Each indicator comes from a single source, so that it keeps its own origins:
- land_animals_killed and live_animals: FAOSTAT (QCL).
- land_animals_killed_for_consumption: our estimate in animals_killed_for_domestic_consumption.
- chickens_killed_for_eggs: our estimate in chickens_killed_for_eggs.
- chickens_killed_for_eggs_for_consumption: our estimate in animals_killed_for_domestic_consumption.
- wild_caught_fish, wild_caught_fish_for_fishmeal_and_fish_oil, farmed_fish and farmed_crustaceans: Fishcount.

Values per person are in indicators of their own (ending in "_per_capita"), since only they also come from population
data.
"""

from owid.catalog import Table
from owid.catalog import processing as pr
from owid.catalog.utils import underscore
from owid.datautils.dataframes import map_series

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Dimensions of all indicators (besides country and year).
DIMENSIONS = ["metric", "animal", "per_capita", "estimate"]

# Value of the estimate dimension for animals that are not estimated as a range.
ESTIMATE_NOT_APPLICABLE = "not_applicable"

# FAOSTAT QCL items of animals slaughtered for meat. "Meat, Total" (all land animals) is the sum of all other items.
# NOTE: Poultry is not included, since it is mostly chickens.
SLAUGHTERED_ITEM_CODES = {
    "00001765": "all_land_animals",  # 'Meat, Total'.
    "00001058": "chickens",  # 'Meat of chickens, fresh or chilled'.
    "00001069": "ducks",  # 'Meat of ducks, fresh or chilled'.
    "00001035": "pigs",  # 'Meat of pig with the bone, fresh or chilled'.
    "00001073": "geese",  # 'Meat of geese, fresh or chilled'.
    "00000977": "sheep",  # 'Meat of sheep, fresh or chilled'.
    "00001141": "rabbits",  # 'Meat of rabbits and hares, fresh or chilled'.
    "00001080": "turkeys",  # 'Meat of turkeys, fresh or chilled'.
    "00001017": "goats",  # 'Meat of goat, fresh or chilled'.
    "00000867": "cattle",  # 'Meat of cattle with the bone, fresh or chilled'.
    "00001151": "other_rodents",  # 'Meat of other domestic rodents, fresh or chilled'.
    "00001089": "pigeons",  # 'Meat of pigeons and other birds n.e.c., fresh, chilled or frozen'.
    "00000947": "buffaloes",  # 'Meat of buffalo, fresh or chilled'.
    "00001097": "horses",  # 'Horse meat, fresh or chilled'.
    "00001127": "camels",  # 'Meat of camels, fresh or chilled'.
    "00001108": "donkeys",  # 'Meat of asses, fresh or chilled'.
    "00001158": "other_camelids",  # 'Meat of other domestic camelids, fresh or chilled'.
    "00001111": "mules",  # 'Meat of mules, fresh or chilled'.
    "00001163": "game_animals",  # 'Game meat, fresh, chilled or frozen'.
}
# FAOSTAT QCL elements of animals slaughtered ("Producing or slaughtered animals", which have different items), in
# total and per person.
SLAUGHTERED_ELEMENT_CODES = {"005320": "total", "005321": "total", "5320pc": "per_capita", "5321pc": "per_capita"}

# FAOSTAT QCL items of live animals.
LIVE_ITEM_CODES = {
    "00000866": "cattle",  # 'Cattle'.
    "00000946": "buffaloes",  # 'Buffalo'.
    "00001057": "chickens",  # 'Chickens'.
    "00001068": "ducks",  # 'Ducks'.
    "00001079": "turkeys",  # 'Turkeys'.
    "00000976": "sheep",  # 'Sheep'.
    "00001016": "goats",  # 'Goats'.
    "00001034": "pigs",  # 'Swine / pigs'.
    "00001096": "horses",  # 'Horses'.
    "00001107": "donkeys",  # 'Asses'.
    "00001110": "mules",  # 'Mules and hinnies'.
    "00001140": "rabbits",  # 'Rabbits'.
    "00001126": "camels",  # 'Camels'.
    "00001072": "geese",  # 'Geese'.
    "00001150": "other_rodents",  # 'Other rodents'.
    "00001157": "other_camelids",  # 'Other camelids'.
}
# FAOSTAT QCL elements of live animals ("Stocks", in different units), in total and per person.
LIVE_ELEMENT_CODES = {
    "005111": "total",
    "005112": "total",
    "005114": "total",
    "5111pc": "per_capita",
    "5112pc": "per_capita",
    "5114pc": "per_capita",
}
# FAOSTAT QCL items and elements of live animals that produce eggs or milk.
LIVE_PRODUCING_ANIMALS = {
    "laying_hens": ("00001062", {"005313": "total", "5313pc": "per_capita"}),  # 'Eggs from hens', 'Laying'.
    "milk_cattle": ("00000882", {"005318": "total", "5318pc": "per_capita"}),  # 'Raw milk of cattle', 'Milk Animals'.
}

# Land animals shown on their own when stacked. All other land animals are added up as "other_land_animals".
MAIN_LAND_ANIMALS = ["chickens", "ducks", "pigs", "geese", "sheep", "rabbits", "turkeys", "goats", "cattle"]
# Same for live animals (where there are about as many buffaloes as rabbits).
MAIN_LIVE_ANIMALS = [
    "chickens",
    "cattle",
    "sheep",
    "ducks",
    "goats",
    "pigs",
    "geese",
    "turkeys",
    "buffaloes",
    "rabbits",
]
OTHER_LAND_ANIMALS = "other_land_animals"
ALL_LAND_ANIMALS = "all_land_animals"

# Fishcount estimates: for each animal, its dataset, table, and the prefix of its columns.
FISH_AND_CRUSTACEANS = {
    "wild_caught_fish": ("number_of_wild_fish_killed_for_food", "number_of_wild_fish_killed_for_food", "n_wild_fish"),
    # NOTE: These fish are also included in wild-caught fish. Only world totals, and no values per person.
    "wild_caught_fish_for_fishmeal_and_fish_oil": (
        "number_of_wild_fish_killed_for_food",
        "number_of_wild_fish_caught_for_fishmeal_and_fish_oil",
        "n_wild_fish_for_fishmeal_and_fish_oil",
    ),
    "farmed_fish": ("number_of_farmed_fish", "number_of_farmed_fish", "n_farmed_fish"),
    "farmed_crustaceans": ("number_of_farmed_crustaceans", "number_of_farmed_crustaceans", "n_farmed_crustaceans"),
}
# Suffix of the columns of each estimate in the Fishcount datasets.
ESTIMATE_SUFFIXES = {"midpoint": "", "lower_limit": "_low", "upper_limit": "_high"}


def split_per_capita(tb: Table, column: str) -> Table:
    # Keep values per person in an indicator of their own, since only they also come from population data.
    tb_total = tb[tb["per_capita"] == "total"]
    tb_per_capita = tb[tb["per_capita"] == "per_capita"].rename(
        columns={column: f"{column}_per_capita"}, errors="raise"
    )

    return pr.concat([tb_total, tb_per_capita], ignore_index=True)


def prepare_qcl(tb_qcl: Table, item_codes: dict[str, str], element_codes: dict[str, str], metric: str, column: str):
    tb = tb_qcl[tb_qcl["item_code"].isin(item_codes) & tb_qcl["element_code"].isin(element_codes)].reset_index(
        drop=True
    )
    tb["animal"] = map_series(tb["item_code"].astype(str), item_codes, warn_on_missing_mappings=True)
    tb["per_capita"] = map_series(tb["element_code"].astype(str), element_codes, warn_on_missing_mappings=True)
    tb = tb.assign(**{"metric": metric, "estimate": ESTIMATE_NOT_APPLICABLE})
    tb = tb[["country", "year"] + DIMENSIONS + ["value"]].rename(columns={"value": column}, errors="raise")
    tb["country"] = tb["country"].astype(str)

    return split_per_capita(tb, column=column)


def add_all_land_animals(tb: Table, column: str) -> Table:
    # FAOSTAT gives no total of live animals, so add up all of them.
    columns = [column, f"{column}_per_capita"]
    tb_all = (
        tb.groupby(["country", "year", "metric", "per_capita", "estimate"], observed=True, as_index=False)
        .agg({name: lambda values: values.sum(min_count=1) for name in columns})
        .assign(**{"animal": ALL_LAND_ANIMALS})
    )

    return pr.concat([tb, tb_all], ignore_index=True)


def add_other_land_animals(tb: Table, column: str, main_animals: list[str] = MAIN_LAND_ANIMALS) -> Table:
    # Add up all land animals other than the main ones (and other than their total).
    columns = [column, f"{column}_per_capita"]
    others = tb[~tb["animal"].isin(main_animals + [ALL_LAND_ANIMALS])]
    tb_other = (
        others.groupby(["country", "year", "metric", "per_capita", "estimate"], observed=True, as_index=False)
        .agg({name: lambda values: values.sum(min_count=1) for name in columns})
        .assign(**{"animal": OTHER_LAND_ANIMALS})
    )

    return pr.concat([tb, tb_other], ignore_index=True)


def prepare_consumption(tb_consumption: Table) -> Table:
    column = "land_animals_killed_for_consumption"
    tables = []
    for per_capita, source_column, new_column in [
        ("total", "killed_for_domestic_supply", column),
        ("per_capita", "killed_for_domestic_supply_per_capita", f"{column}_per_capita"),
    ]:
        tb = tb_consumption[["country", "year", "animal", source_column]].rename(
            columns={source_column: new_column}, errors="raise"
        )
        tables.append(tb.assign(**{"per_capita": per_capita}).dropna(subset=[new_column]))
    tb = pr.concat(tables, ignore_index=True)
    tb["animal"] = tb["animal"].astype(str).map(underscore)
    # Poultry is not included, since it is mostly chickens.
    tb = tb[tb["animal"] != "poultry"].reset_index(drop=True)
    tb = tb.assign(**{"metric": "animals_killed_for_consumption", "estimate": ESTIMATE_NOT_APPLICABLE})

    return add_other_land_animals(tb[["country", "year"] + DIMENSIONS + [column, f"{column}_per_capita"]], column)


def prepare_chickens_killed_for_eggs(tb_eggs: Table, source_column: str, metric: str, column: str) -> Table:
    tables = []
    for per_capita, suffix in [("total", ""), ("per_capita", "_per_capita")]:
        tb = tb_eggs[["country", "year", f"{source_column}{suffix}"]].rename(
            columns={f"{source_column}{suffix}": f"{column}{suffix}"}, errors="raise"
        )
        tables.append(tb.assign(**{"per_capita": per_capita}).dropna(subset=[f"{column}{suffix}"]))
    tb = pr.concat(tables, ignore_index=True)
    tb = tb.assign(**{"metric": metric, "animal": "chickens_killed_for_eggs", "estimate": ESTIMATE_NOT_APPLICABLE})

    return tb[["country", "year"] + DIMENSIONS + [column, f"{column}_per_capita"]].reset_index(drop=True)


def prepare_fish_and_crustaceans(tb: Table, animal: str, prefix: str) -> Table:
    # Values per person, where the source has them.
    suffixes_per_capita = {"total": ""}
    if f"{prefix}_per_capita" in tb.columns:
        suffixes_per_capita["per_capita"] = "_per_capita"
    tables = []
    for estimate, suffix in ESTIMATE_SUFFIXES.items():
        for per_capita, suffix_per_capita in suffixes_per_capita.items():
            source_column = f"{prefix}{suffix}{suffix_per_capita}"
            new_column = f"{animal}{suffix_per_capita}"
            tb_estimate = tb[["country", "year", source_column]].rename(
                columns={source_column: new_column}, errors="raise"
            )
            tb_estimate = tb_estimate.assign(**{"per_capita": per_capita, "estimate": estimate})
            tables.append(tb_estimate.dropna(subset=[new_column]))
    tb = pr.concat(tables, ignore_index=True)
    tb = tb.assign(**{"metric": "animals_killed", "animal": animal})

    return tb[
        ["country", "year"] + DIMENSIONS + [f"{animal}{suffix}" for suffix in suffixes_per_capita.values()]
    ].reset_index(drop=True)


def add_descriptions_from_producer(tb: Table, tb_qcl_flat: Table) -> None:
    # Take FAOSTAT's description of each item (from the wide table, where each column is an item and element).
    for column, item_codes, element_codes in [
        ("land_animals_killed", SLAUGHTERED_ITEM_CODES, SLAUGHTERED_ELEMENT_CODES),
        ("live_animals", LIVE_ITEM_CODES, LIVE_ELEMENT_CODES),
    ]:
        descriptions = {}
        for flat_column in tb_qcl_flat.columns:
            for item_code, animal in item_codes.items():
                if any(
                    f"__{item_code}__" in flat_column and f"__{element}__" in flat_column for element in element_codes
                ):
                    descriptions[animal] = tb_qcl_flat[flat_column].metadata.description_from_producer
        if column == "live_animals":
            for animal, (item_code, elements) in LIVE_PRODUCING_ANIMALS.items():
                for flat_column in tb_qcl_flat.columns:
                    if any(
                        f"__{item_code}__" in flat_column and f"__{element}__" in flat_column for element in elements
                    ):
                        descriptions[animal] = tb_qcl_flat[flat_column].metadata.description_from_producer
        template = "".join(
            f'<% {"if" if i == 0 else "elif"} animal == "{animal}" %>{description}'
            for i, (animal, description) in enumerate(descriptions.items())
            if description
        )
        for variable in [column, f"{column}_per_capita"]:
            tb[variable].metadata.description_from_producer = f"{template}<% endif %>" if template else None


def add_descriptions_processing(tb: Table, sources: dict[str, tuple[Table, str]]) -> None:
    # pr.concat drops description_processing, so take it from the column each indicator comes from.
    for column, (tb_source, source_column) in sources.items():
        for suffix in ["", "_per_capita"]:
            description = tb_source[f"{source_column}{suffix}"].metadata.description_processing
            assert description, f"No description_processing in the source of {column}{suffix}."
            tb[f"{column}{suffix}"].metadata.description_processing = description


def sanity_check_inputs(tb_qcl: Table) -> None:
    # FAOSTAT has a category of other mammals slaughtered for meat ("Other meat of mammals"). It is not shown as an
    # animal of its own (it is only counted among all land animals), because only France reports it, and only until 2017.
    # NOTE: If this fails, FAOSTAT reports other mammals for more countries or years: consider adding them as an animal.
    other_mammals = tb_qcl[
        (tb_qcl["item_code"] == "00001166")
        & tb_qcl["element_code"].isin(list(SLAUGHTERED_ELEMENT_CODES))
        & tb_qcl["value"].notna()
    ]
    error = "Other mammals slaughtered for meat are now reported by more countries, or after 2017."
    assert set(other_mammals["country"]) == {
        "France",
        # Regions that include it.
        "Europe",
        "Europe (FAO)",
        "European Union (27)",
        "High-income countries",
        "Western Europe (FAO)",
        "World",
    }, error
    assert other_mammals["year"].max() == 2017, error


def sanity_check_outputs(tb: Table) -> None:
    error = "Negative numbers of animals."
    assert (tb.drop(columns=["country", "year"] + DIMENSIONS).fillna(0) >= 0).all().all(), error

    # The main land animals and the other land animals must add up to all land animals, so that they can be stacked.
    for metric, column, main_animals in [
        ("animals_killed", "land_animals_killed", MAIN_LAND_ANIMALS),
        ("animals_killed_for_consumption", "land_animals_killed_for_consumption", MAIN_LAND_ANIMALS),
        ("animals_alive", "live_animals", MAIN_LIVE_ANIMALS),
    ]:
        world = tb[(tb["country"] == "World") & (tb["metric"] == metric) & (tb["per_capita"] == "total")]
        stacked = (
            world[world["animal"].isin(main_animals + [OTHER_LAND_ANIMALS])]
            .groupby("year", as_index=False)
            .agg({column: "sum"})
        )
        total = world[world["animal"] == ALL_LAND_ANIMALS][["year", column]]
        compared = pr.merge(stacked, total, on="year", suffixes=("_stacked", "_total")).dropna()
        assert len(compared) > 0, f"No world data to compare for {column}."
        difference = (compared[f"{column}_stacked"] - compared[f"{column}_total"]).abs()
        error = f"The main and other land animals do not add up to all land animals ({column})."
        assert (difference <= 1e-5 * compared[f"{column}_total"]).all(), error

    # Only Austria reports game animals, and only until 2017. So their world total would be misleading, and the multidim
    # of animals killed does not show them on their own.
    # NOTE: If this fails, FAOSTAT reports game animals for more countries or years: consider showing them on their own.
    game = tb[(tb["animal"] == "game_animals") & tb["land_animals_killed"].notna()]
    error = "Game animals are now reported by more countries, or after 2017."
    assert set(game["country"]) == {
        "Austria",
        # Regions that include it.
        "Europe",
        "Europe (FAO)",
        "European Union (27)",
        "High-income countries",
        "Western Europe (FAO)",
        "World",
    }, error
    assert game["year"].max() == 2017, error

    # The lower and upper estimates of fish and crustaceans must enclose the midpoint.
    for animal in FISH_AND_CRUSTACEANS:
        estimates = (
            tb[tb["animal"] == animal]
            .pivot(index=["country", "year", "per_capita"], columns="estimate", values=animal)
            .dropna()
        )
        assert len(estimates) > 0, f"No estimates for {animal}."
        error = f"Midpoint of {animal} outside of its range."
        assert (estimates["lower_limit"] <= estimates["midpoint"] * (1 + 1e-6)).all(), error
        assert (estimates["midpoint"] <= estimates["upper_limit"] * (1 + 1e-6)).all(), error


def run() -> None:
    #
    # Load inputs.
    #
    # NOTE: FAOSTAT tables are large; keep their categoricals, or the staging server runs out of memory.
    ds_qcl = paths.load_dataset("faostat_qcl")
    tb_qcl = ds_qcl.read("faostat_qcl", safe_types=False)
    # The wide table has FAOSTAT's description of each item.
    tb_qcl_flat = ds_qcl.read("faostat_qcl_flat", load_data=False)
    ds_consumption = paths.load_dataset("animals_killed_for_domestic_consumption")
    tb_consumption = ds_consumption.read("animals_killed_for_domestic_consumption")
    tb_eggs_consumption = ds_consumption.read("chickens_killed_for_eggs")
    tb_eggs = paths.load_dataset("chickens_killed_for_eggs").read("chickens_killed_for_eggs")
    tables_fish = {
        animal: paths.load_dataset(dataset).read(table) for animal, (dataset, table, _) in FISH_AND_CRUSTACEANS.items()
    }

    #
    # Process data.
    #
    # Sanity checks on inputs.
    sanity_check_inputs(tb_qcl)

    # Land animals slaughtered in each country, including the other land animals added up.
    tb_killed = prepare_qcl(
        tb_qcl,
        item_codes=SLAUGHTERED_ITEM_CODES,
        element_codes=SLAUGHTERED_ELEMENT_CODES,
        metric="animals_killed",
        column="land_animals_killed",
    )
    tb_killed = add_other_land_animals(tb_killed, column="land_animals_killed")

    # Live animals, including their total and the other land animals added up.
    tb_live = prepare_qcl(
        tb_qcl,
        item_codes=LIVE_ITEM_CODES,
        element_codes=LIVE_ELEMENT_CODES,
        metric="animals_alive",
        column="live_animals",
    )
    tb_live = add_all_land_animals(tb_live, column="live_animals")
    tb_live = add_other_land_animals(tb_live, column="live_animals", main_animals=MAIN_LIVE_ANIMALS)

    # Laying hens and cattle used for milk (added after the total, since they are already counted among chickens and
    # cattle).
    tables_live = [tb_live]
    for animal, (item_code, element_codes) in LIVE_PRODUCING_ANIMALS.items():
        tables_live.append(
            prepare_qcl(
                tb_qcl,
                item_codes={item_code: animal},
                element_codes=element_codes,
                metric="animals_alive",
                column="live_animals",
            )
        )

    # Combine all animals.
    tb = pr.concat(
        [
            tb_killed,
            *tables_live,
            prepare_consumption(tb_consumption),
            prepare_chickens_killed_for_eggs(
                tb_eggs, source_column="chickens_killed", metric="animals_killed", column="chickens_killed_for_eggs"
            ),
            prepare_chickens_killed_for_eggs(
                tb_eggs_consumption,
                source_column="killed_for_domestic_supply",
                metric="animals_killed_for_consumption",
                column="chickens_killed_for_eggs_for_consumption",
            ),
            *[
                prepare_fish_and_crustaceans(tables_fish[animal], animal=animal, prefix=prefix)
                for animal, (_, _, prefix) in FISH_AND_CRUSTACEANS.items()
            ],
        ],
        ignore_index=True,
    )
    sanity_check_outputs(tb)

    # Improve table format.
    tb = tb.format(keys=["country", "year"] + DIMENSIONS, short_name=paths.short_name)
    add_descriptions_from_producer(tb, tb_qcl_flat=tb_qcl_flat)
    add_descriptions_processing(
        tb,
        sources={
            "land_animals_killed_for_consumption": (tb_consumption, "killed_for_domestic_supply"),
            "chickens_killed_for_eggs": (tb_eggs, "chickens_killed"),
            "chickens_killed_for_eggs_for_consumption": (tb_eggs_consumption, "killed_for_domestic_supply"),
            "wild_caught_fish": (tables_fish["wild_caught_fish"], "n_wild_fish"),
        },
    )

    #
    # Save outputs.
    #
    # Create a new garden dataset.
    ds_garden = paths.create_dataset(tables=[tb])
    ds_garden.save()
