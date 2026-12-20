"""Numbers of animals killed for food, and of live farmed animals, for the animal welfare multidims.

Each table holds the indicators that share the same dimension:
- land_animals_killed (by animal): land animals killed for meat, counted where they are killed (FAOSTAT QCL) or where
  their meat is consumed (our estimate in animals_killed_for_domestic_consumption).
- chickens_killed_for_eggs: chickens killed in egg production, counted where they are killed (our estimate in
  chickens_killed_for_eggs) or where the eggs are consumed (our estimate in animals_killed_for_domestic_consumption).
- fish_and_crustaceans_killed (by estimate: midpoint, lower limit, and upper limit): Fishcount.
- live_animals (by animal): FAOSTAT QCL.
- live_animals_stacked (by animal): the same live animals, only in the years with data on chickens, for the view that
  stacks them.

Each indicator comes from a single source, so that it keeps its own origins. For the same reason, values per person
are indicators of their own (ending in "_per_capita"), since only they also come from population data.
"""

from owid.catalog import Table
from owid.catalog import processing as pr
from owid.catalog.utils import underscore
from owid.datautils.dataframes import map_series

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# FAOSTAT QCL items of animals slaughtered for meat. "Meat, Total" (land animals) is the sum of all other items.
# NOTE: Poultry is not included, since it is mostly chickens.
SLAUGHTERED_ITEM_CODES = {
    # 'Meat, Total'.
    "00001765": "land_animals",
    # 'Meat of chickens, fresh or chilled'.
    "00001058": "chickens",
    # 'Meat of ducks, fresh or chilled'.
    "00001069": "ducks",
    # 'Meat of pig with the bone, fresh or chilled'.
    "00001035": "pigs",
    # 'Meat of geese, fresh or chilled'.
    "00001073": "geese",
    # 'Meat of sheep, fresh or chilled'.
    "00000977": "sheep",
    # 'Meat of rabbits and hares, fresh or chilled'.
    "00001141": "rabbits",
    # 'Meat of turkeys, fresh or chilled'.
    "00001080": "turkeys",
    # 'Meat of goat, fresh or chilled'.
    "00001017": "goats",
    # 'Meat of cattle with the bone, fresh or chilled'.
    "00000867": "cattle",
    # 'Meat of other domestic rodents, fresh or chilled'.
    "00001151": "other_rodents",
    # 'Meat of pigeons and other birds n.e.c., fresh, chilled or frozen'.
    "00001089": "pigeons",
    # 'Meat of buffalo, fresh or chilled'.
    "00000947": "buffaloes",
    # 'Horse meat, fresh or chilled'.
    "00001097": "horses",
    # 'Meat of camels, fresh or chilled'.
    "00001127": "camels",
    # 'Meat of asses, fresh or chilled'.
    "00001108": "donkeys",
    # 'Meat of other domestic camelids, fresh or chilled'.
    "00001158": "other_camelids",
    # 'Meat of mules, fresh or chilled'.
    "00001111": "mules",
    # 'Game meat, fresh, chilled or frozen'.
    "00001163": "game_animals",
}
# FAOSTAT QCL elements of animals slaughtered ("Producing or slaughtered animals", which have different items), in
# total and per person.
SLAUGHTERED_ELEMENT_CODES = {"total": ["005320", "005321"], "per_capita": ["5320pc", "5321pc"]}

# FAOSTAT QCL items of live animals.
LIVE_ITEM_CODES = {
    # 'Cattle'.
    "00000866": "cattle",
    # 'Buffalo'.
    "00000946": "buffaloes",
    # 'Chickens'.
    "00001057": "chickens",
    # 'Ducks'.
    "00001068": "ducks",
    # 'Turkeys'.
    "00001079": "turkeys",
    # 'Sheep'.
    "00000976": "sheep",
    # 'Goats'.
    "00001016": "goats",
    # 'Swine / pigs'.
    "00001034": "pigs",
    # 'Horses'.
    "00001096": "horses",
    # 'Asses'.
    "00001107": "donkeys",
    # 'Mules and hinnies'.
    "00001110": "mules",
    # 'Rabbits'.
    "00001140": "rabbits",
    # 'Camels'.
    "00001126": "camels",
    # 'Geese'.
    "00001072": "geese",
    # 'Other rodents'.
    "00001150": "other_rodents",
    # 'Other camelids'.
    "00001157": "other_camelids",
}
# FAOSTAT QCL elements of live animals ("Stocks", in different units), in total and per person.
LIVE_ELEMENT_CODES = {"total": ["005111", "005112", "005114"], "per_capita": ["5111pc", "5112pc", "5114pc"]}
# FAOSTAT QCL items and elements of live animals that produce eggs or milk.
LIVE_PRODUCING_ANIMALS = {
    # 'Eggs from hens', 'Laying'.
    "laying_hens": ("00001062", {"total": ["005313"], "per_capita": ["5313pc"]}),
    # 'Raw milk of cattle', 'Milk Animals'.
    "dairy_cows": ("00000882", {"total": ["005318"], "per_capita": ["5318pc"]}),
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
# All land animals added up.
LAND_ANIMALS = "land_animals"

# Fishcount estimates: for each indicator, its dataset, table, and the prefix of its columns.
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


def prepare_qcl(tb_qcl: Table, item_codes: dict[str, str], element_codes: dict[str, list[str]], column: str) -> Table:
    """Number of animals of each item, in total (in the given column) and per person (in a column of its own)."""
    keys = ["country", "year", "animal"]
    tb = tb_qcl[tb_qcl["item_code"].isin(item_codes)].reset_index(drop=True)
    tb["animal"] = map_series(tb["item_code"].astype(str), item_codes, warn_on_missing_mappings=True)
    tb["country"] = tb["country"].astype(str)
    tb_total = tb[tb["element_code"].isin(element_codes["total"])][keys + ["value"]]
    tb_per_capita = tb[tb["element_code"].isin(element_codes["per_capita"])][keys + ["value"]]

    return pr.merge(
        tb_total.rename(columns={"value": column}, errors="raise"),
        tb_per_capita.rename(columns={"value": f"{column}_per_capita"}, errors="raise"),
        on=keys,
        how="outer",
    )


def add_land_animals(tb: Table, column: str) -> Table:
    # FAOSTAT gives no total of live animals, so add up all of them.
    columns = [column, f"{column}_per_capita"]
    tb_all = (
        tb.groupby(["country", "year"], observed=True, as_index=False)
        .agg({name: lambda values: values.sum(min_count=1) for name in columns})
        .assign(**{"animal": LAND_ANIMALS})
    )
    tb_all = keep_years_with_chickens(tb_all, tb_animals=tb, columns=columns)

    return pr.concat([tb, tb_all], ignore_index=True)


def keep_years_with_chickens(tb: Table, tb_animals: Table, columns: list[str]) -> Table:
    # Chickens are usually the most numerous land animal, so without them, a total (or a stack) of land animals would be
    # far too low. Keep values only where chickens have data.
    chickens = tb_animals[tb_animals["animal"] == "chickens"][["country", "year", *columns]]
    tb = pr.merge(tb, chickens, on=["country", "year"], how="left", suffixes=("", "_chickens"))
    for name in columns:
        tb.loc[tb[f"{name}_chickens"].isna(), name] = None

    return tb.drop(columns=[f"{name}_chickens" for name in columns]).dropna(subset=columns, how="all")


def prepare_live_animals_stacked(tb_live: Table) -> Table:
    # A stacked chart counts a missing animal as zero, so it would drop in the years without chickens. So the view that
    # stacks live animals uses a copy of them, only in the years with data on chickens (like the total).
    columns = ["live_animals", "live_animals_per_capita"]
    tb = tb_live[tb_live["animal"].isin(MAIN_LIVE_ANIMALS + [OTHER_LAND_ANIMALS])].reset_index(drop=True)

    return keep_years_with_chickens(tb, tb_animals=tb, columns=columns)


def add_other_land_animals(tb: Table, column: str, main_animals: list[str] = MAIN_LAND_ANIMALS) -> Table:
    # Add up all land animals other than the main ones (and other than their total).
    columns = [column, f"{column}_per_capita"]
    others = tb[~tb["animal"].isin(main_animals + [LAND_ANIMALS])]
    tb_other = (
        others.groupby(["country", "year"], observed=True, as_index=False)
        .agg({name: lambda values: values.sum(min_count=1) for name in columns})
        .assign(**{"animal": OTHER_LAND_ANIMALS})
    )

    return pr.concat([tb, tb_other], ignore_index=True)


def prepare_consumption(tb_consumption: Table) -> Table:
    column = "land_animals_killed_based_on_consumption"
    tb = tb_consumption[
        ["country", "year", "animal", "killed_for_domestic_supply", "killed_for_domestic_supply_per_capita"]
    ].rename(
        columns={
            "killed_for_domestic_supply": column,
            "killed_for_domestic_supply_per_capita": f"{column}_per_capita",
        },
        errors="raise",
    )
    tb["animal"] = tb["animal"].astype(str).map(underscore)

    return add_other_land_animals(tb, column)


def prepare_chickens_killed_for_eggs(tb_eggs: Table, tb_eggs_consumption: Table) -> Table:
    column = "chickens_killed_for_eggs"

    return pr.merge(
        tb_eggs[["country", "year", "chickens_killed", "chickens_killed_per_capita"]].rename(
            columns={"chickens_killed": column, "chickens_killed_per_capita": f"{column}_per_capita"}, errors="raise"
        ),
        tb_eggs_consumption[
            ["country", "year", "killed_for_domestic_supply", "killed_for_domestic_supply_per_capita"]
        ].rename(
            columns={
                "killed_for_domestic_supply": f"{column}_based_on_consumption",
                "killed_for_domestic_supply_per_capita": f"{column}_based_on_consumption_per_capita",
            },
            errors="raise",
        ),
        on=["country", "year"],
        how="outer",
    )


def prepare_fish_and_crustaceans(tables_fish: dict[str, Table]) -> Table:
    """Number of fish and crustaceans, with one row for each estimate (midpoint, lower limit, and upper limit)."""
    tables_indicators = []
    for indicator, (_, _, prefix) in FISH_AND_CRUSTACEANS.items():
        tb_source = tables_fish[indicator]
        tables = []
        for estimate, suffix in ESTIMATE_SUFFIXES.items():
            columns = {f"{prefix}{suffix}": indicator}
            # Values per person, where the source has them.
            if f"{prefix}{suffix}_per_capita" in tb_source.columns:
                columns[f"{prefix}{suffix}_per_capita"] = f"{indicator}_per_capita"
            tb_estimate = tb_source[["country", "year", *columns]].rename(columns=columns, errors="raise")
            tables.append(tb_estimate.assign(**{"estimate": estimate}))
        tables_indicators.append(pr.concat(tables, ignore_index=True))

    return pr.multi_merge(tables_indicators, on=["country", "year", "estimate"], how="outer")


def add_descriptions_from_producer(
    tb: Table, tb_qcl_flat: Table, column: str, items: dict[str, tuple[str, list[str]]]
) -> None:
    # Take FAOSTAT's description of each item (from the wide table, where each column is an item and element).
    descriptions = {}
    for animal, (item_code, element_codes) in items.items():
        for flat_column in tb_qcl_flat.columns:
            if f"__{item_code}__" in flat_column and any(f"__{element}__" in flat_column for element in element_codes):
                descriptions[animal] = tb_qcl_flat[flat_column].metadata.description_from_producer
    template = "".join(
        f'<% {"if" if i == 0 else "elif"} animal == "{animal}" %>{description}'
        for i, (animal, description) in enumerate(descriptions.items())
        if description
    )
    for variable in [column, f"{column}_per_capita"]:
        tb[variable].metadata.description_from_producer = f"{template}<% endif %>" if template else None


def add_descriptions_processing(tb: Table, sources: dict[str, tuple[Table, str]]) -> None:
    # pr.merge and pr.concat drop description_processing, so take it from the column each indicator comes from.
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
        & tb_qcl["element_code"].isin(SLAUGHTERED_ELEMENT_CODES["total"] + SLAUGHTERED_ELEMENT_CODES["per_capita"])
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


def sanity_check_outputs(
    tb_killed: Table, tb_eggs: Table, tb_fish: Table, tb_live: Table, tb_live_stacked: Table
) -> None:
    error = "Negative numbers of animals."
    for tb, keys in [
        (tb_killed, ["country", "year", "animal"]),
        (tb_eggs, ["country", "year"]),
        (tb_fish, ["country", "year", "estimate"]),
        (tb_live, ["country", "year", "animal"]),
    ]:
        assert (tb.drop(columns=keys).fillna(0) >= 0).all().all(), error

    # The main land animals and the other land animals must add up to all land animals, so that they can be stacked.
    for tb, column, main_animals in [
        (tb_killed, "land_animals_killed", MAIN_LAND_ANIMALS),
        (tb_killed, "land_animals_killed_based_on_consumption", MAIN_LAND_ANIMALS),
        (tb_live, "live_animals", MAIN_LIVE_ANIMALS),
    ]:
        stacked = (
            tb[tb["animal"].isin(main_animals + [OTHER_LAND_ANIMALS])]
            .groupby(["country", "year"], observed=True, as_index=False)
            .agg({column: "sum"})
        )
        total = tb[tb["animal"] == LAND_ANIMALS][["country", "year", column]]
        compared = pr.merge(stacked, total, on=["country", "year"], suffixes=("_stacked", "_total")).dropna()
        assert (compared["country"] == "World").any(), f"No world data to compare for {column}."
        difference = (compared[f"{column}_stacked"] - compared[f"{column}_total"]).abs()
        error = f"The main and other land animals do not add up to all land animals ({column})."
        # FAOSTAT's total of meat differs slightly from the sum of its animals in a few countries and regions (by less
        # than 0.1%), so allow a difference of up to 1%.
        assert (difference <= 1e-2 * compared[f"{column}_total"]).all(), error

    # There must be no total of live land animals without chickens (see add_land_animals).
    totals = tb_live[(tb_live["animal"] == LAND_ANIMALS) & tb_live["live_animals"].notna()]
    chickens = tb_live[(tb_live["animal"] == "chickens") & tb_live["live_animals"].notna()]
    error = "There are totals of live land animals without chickens."
    assert set(zip(totals["country"], totals["year"])) <= set(zip(chickens["country"], chickens["year"])), error

    # The stacked live animals must cover the same years as their total, so that the stack never drops.
    stacked = tb_live_stacked[tb_live_stacked["live_animals"].notna()]
    error = "The stacked live animals do not cover the same years as the total of live land animals."
    assert set(zip(stacked["country"], stacked["year"])) == set(zip(totals["country"], totals["year"])), error

    # Only Austria reports game animals, and only until 2017. So their world total would be misleading, and the multidim
    # of animals killed does not show them on their own.
    # NOTE: If this fails, FAOSTAT reports game animals for more countries or years: consider showing them on their own.
    game = tb_killed[(tb_killed["animal"] == "game_animals") & tb_killed["land_animals_killed"].notna()]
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
    for indicator in FISH_AND_CRUSTACEANS:
        estimates = tb_fish.pivot(index=["country", "year"], columns="estimate", values=indicator).dropna()
        assert len(estimates) > 0, f"No estimates for {indicator}."
        error = f"Midpoint of {indicator} outside of its range."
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
        indicator: paths.load_dataset(dataset).read(table)
        for indicator, (dataset, table, _) in FISH_AND_CRUSTACEANS.items()
    }

    #
    # Process data.
    #
    # Sanity checks on inputs.
    sanity_check_inputs(tb_qcl)

    # Land animals killed for meat, counted where they are killed and where their meat is consumed, including the
    # other land animals added up.
    tb_killed = prepare_qcl(
        tb_qcl,
        item_codes=SLAUGHTERED_ITEM_CODES,
        element_codes=SLAUGHTERED_ELEMENT_CODES,
        column="land_animals_killed",
    )
    tb_killed = add_other_land_animals(tb_killed, column="land_animals_killed")
    tb_killed = pr.merge(tb_killed, prepare_consumption(tb_consumption), on=["country", "year", "animal"], how="outer")

    # Chickens killed in egg production, counted where they are killed and where the eggs are consumed.
    tb_eggs_killed = prepare_chickens_killed_for_eggs(tb_eggs=tb_eggs, tb_eggs_consumption=tb_eggs_consumption)

    # Fish and crustaceans killed.
    tb_fish = prepare_fish_and_crustaceans(tables_fish)

    # Live animals, including their total and the other land animals added up.
    tb_live = prepare_qcl(tb_qcl, item_codes=LIVE_ITEM_CODES, element_codes=LIVE_ELEMENT_CODES, column="live_animals")
    tb_live = add_land_animals(tb_live, column="live_animals")
    tb_live = add_other_land_animals(tb_live, column="live_animals", main_animals=MAIN_LIVE_ANIMALS)
    # Laying hens and dairy cows (added after the total, since they are already counted among chickens and cattle).
    tables_live = [tb_live]
    for animal, (item_code, element_codes) in LIVE_PRODUCING_ANIMALS.items():
        tables_live.append(
            prepare_qcl(tb_qcl, item_codes={item_code: animal}, element_codes=element_codes, column="live_animals")
        )
    tb_live = pr.concat(tables_live, ignore_index=True)
    tb_live_stacked = prepare_live_animals_stacked(tb_live)

    sanity_check_outputs(
        tb_killed=tb_killed, tb_eggs=tb_eggs_killed, tb_fish=tb_fish, tb_live=tb_live, tb_live_stacked=tb_live_stacked
    )

    # Game animals have no view of their own, since only Austria reports them (see sanity_check_outputs). They are
    # still counted among all land animals and the other land animals.
    tb_killed = tb_killed[tb_killed["animal"] != "game_animals"].reset_index(drop=True)

    # Improve table formats.
    tb_killed = tb_killed.format(keys=["country", "year", "animal"], short_name="land_animals_killed")
    tb_eggs_killed = tb_eggs_killed.format(keys=["country", "year"], short_name="chickens_killed_for_eggs")
    tb_fish = tb_fish.format(keys=["country", "year", "estimate"], short_name="fish_and_crustaceans_killed")
    tb_live = tb_live.format(keys=["country", "year", "animal"], short_name="live_animals")
    tb_live_stacked = tb_live_stacked.format(keys=["country", "year", "animal"], short_name="live_animals_stacked")

    # Add FAOSTAT's description of each animal.
    add_descriptions_from_producer(
        tb_killed,
        tb_qcl_flat=tb_qcl_flat,
        column="land_animals_killed",
        items={
            animal: (item_code, SLAUGHTERED_ELEMENT_CODES["total"] + SLAUGHTERED_ELEMENT_CODES["per_capita"])
            for item_code, animal in SLAUGHTERED_ITEM_CODES.items()
        },
    )
    add_descriptions_from_producer(
        tb_live,
        tb_qcl_flat=tb_qcl_flat,
        column="live_animals",
        items={
            **{
                animal: (item_code, LIVE_ELEMENT_CODES["total"] + LIVE_ELEMENT_CODES["per_capita"])
                for item_code, animal in LIVE_ITEM_CODES.items()
            },
            **{
                animal: (item_code, element_codes["total"] + element_codes["per_capita"])
                for animal, (item_code, element_codes) in LIVE_PRODUCING_ANIMALS.items()
            },
        },
    )

    # Add our description of how each estimate is made.
    add_descriptions_processing(
        tb_killed,
        sources={"land_animals_killed_based_on_consumption": (tb_consumption, "killed_for_domestic_supply")},
    )
    add_descriptions_processing(
        tb_eggs_killed,
        sources={
            "chickens_killed_for_eggs": (tb_eggs, "chickens_killed"),
            "chickens_killed_for_eggs_based_on_consumption": (tb_eggs_consumption, "killed_for_domestic_supply"),
        },
    )
    add_descriptions_processing(
        tb_fish,
        sources={
            "wild_caught_fish": (tables_fish["wild_caught_fish"], "n_wild_fish"),
            "farmed_fish": (tables_fish["farmed_fish"], "n_farmed_fish"),
            "farmed_crustaceans": (tables_fish["farmed_crustaceans"], "n_farmed_crustaceans"),
        },
    )

    #
    # Save outputs.
    #
    # Create a new garden dataset.
    ds_garden = paths.create_dataset(tables=[tb_killed, tb_eggs_killed, tb_fish, tb_live, tb_live_stacked])
    ds_garden.save()
