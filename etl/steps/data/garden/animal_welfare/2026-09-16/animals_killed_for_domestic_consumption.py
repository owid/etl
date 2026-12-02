"""Estimate the number of land animals killed to supply each country's own consumption of meat, for each animal.

Our other indicators (animal_welfare/*/animals_used_for_food) count animals where they are killed. That attributes
exported meat to the exporting country, so big exporters look worse than their diets warrant, and big importers look
better. Here we instead attribute animals to the country that consumes the meat, for each animal:

    animals killed for consumption = animals killed in the country * (meat supplied / meat produced)

All quantities come from FAOSTAT:
- The animals killed come from QCL. Meat of an animal that the country does not produce itself is converted at the
  world's number of animals killed per tonne produced.
- The meat supplied and produced come from the Food Balances (FBS), which report groups of animals (e.g. poultry), and
  include processed meat (e.g. ham and sausages) converted back to carcass weight. Each group is split into its
  animals (e.g. chickens and turkeys) in proportion to their supply in the Supply Utilization Accounts (SCL), which
  start in 2010.
- FBS report the remaining animals (horses, rabbits, camels...) as "Meat, Other", together with processed meat of
  unknown species. So, for those animals, the meat supplied and produced come from SCL directly.
- FBS and SCL often report a different meat production than QCL, so the meat supplied and produced must come from
  the same source: the ratio between them is what carries over to QCL's animals killed.

A second table does the same for chickens killed in egg production (from our chickens_killed_for_eggs dataset), with
the eggs supplied and produced from FBS.
"""

from typing import Any

from owid.catalog import Table
from owid.catalog import processing as pr
from structlog import get_logger

from etl.data_helpers import geo
from etl.helpers import PathFinder

log = get_logger()

paths = PathFinder(__file__)

# Regions to create aggregates for.
REGIONS = list(geo.REGIONS) + ["World"]

# For each animal: its FBS item code (None if its supply comes from SCL directly), its QCL item code (for the animals
# killed and the meat produced), and its SCL item codes (for its supply). The animals and their QCL items are those of
# animals_used_for_food, except game animals, which FAOSTAT does not count.
# Several animals can share one FBS item (e.g. "Meat, poultry"), whose supply is then split among them.
# NOTE: The comment above each item code is the name of that item in that dataset.
ANIMALS: dict[str, dict[str, Any]] = {
    "cattle": {
        # Meat, beef and buffalo.
        "fbs_item_code": "00002731",
        # Meat of cattle with the bone, fresh or chilled.
        "qcl_item_code": "00000867",
        "scl_item_codes": [
            # Meat of cattle with the bone, fresh or chilled.
            "00000867",
            # Meat of cattle boneless, fresh or chilled.
            "00000870",
        ],
    },
    "buffaloes": {
        # Meat, beef and buffalo.
        "fbs_item_code": "00002731",
        # Meat, buffalo.
        "qcl_item_code": "00000947",
        # Meat of buffalo, fresh or chilled.
        "scl_item_codes": ["00000947"],
    },
    "sheep": {
        # Meat, sheep and goat.
        "fbs_item_code": "00002732",
        # Meat, lamb and mutton.
        "qcl_item_code": "00000977",
        # Meat of sheep, fresh or chilled.
        "scl_item_codes": ["00000977"],
    },
    "goats": {
        # Meat, sheep and goat.
        "fbs_item_code": "00002732",
        # Meat, goat.
        "qcl_item_code": "00001017",
        # Meat of goat, fresh or chilled.
        "scl_item_codes": ["00001017"],
    },
    "pigs": {
        # Meat, pig.
        "fbs_item_code": "00002733",
        # Meat, pig.
        "qcl_item_code": "00001035",
        "scl_item_codes": [
            # Meat of pig with the bone, fresh or chilled.
            "00001035",
            # Meat of pig boneless, fresh or chilled.
            "00001038",
        ],
    },
    "chickens": {
        # Meat, poultry.
        "fbs_item_code": "00002734",
        # Meat, chicken.
        "qcl_item_code": "00001058",
        # Meat of chickens, fresh or chilled.
        "scl_item_codes": ["00001058"],
    },
    "ducks": {
        # Meat, poultry.
        "fbs_item_code": "00002734",
        # Meat, duck.
        "qcl_item_code": "00001069",
        # Meat of ducks, fresh or chilled.
        "scl_item_codes": ["00001069"],
    },
    "geese": {
        # Meat, poultry.
        "fbs_item_code": "00002734",
        # Meat, goose and guinea fowl.
        "qcl_item_code": "00001073",
        # Meat of geese, fresh or chilled.
        "scl_item_codes": ["00001073"],
    },
    "turkeys": {
        # Meat, poultry.
        "fbs_item_code": "00002734",
        # Meat, turkey.
        "qcl_item_code": "00001080",
        # Meat of turkeys, fresh or chilled.
        "scl_item_codes": ["00001080"],
    },
    "pigeons": {
        # Meat, poultry.
        "fbs_item_code": "00002734",
        # Meat of pigeons and other birds n.e.c., fresh, chilled or frozen.
        "qcl_item_code": "00001089",
        # Meat of pigeons and other birds n.e.c., fresh, chilled or frozen.
        "scl_item_codes": ["00001089"],
    },
    "horses": {
        "fbs_item_code": None,
        # Meat, horse.
        "qcl_item_code": "00001097",
        # Horse meat, fresh or chilled.
        "scl_item_codes": ["00001097"],
    },
    "donkeys": {
        "fbs_item_code": None,
        # Meat, ass.
        "qcl_item_code": "00001108",
        # Meat of asses, fresh or chilled.
        "scl_item_codes": ["00001108"],
    },
    "mules": {
        "fbs_item_code": None,
        # Meat, mule.
        "qcl_item_code": "00001111",
        # Meat of mules, fresh or chilled.
        "scl_item_codes": ["00001111"],
    },
    "camels": {
        "fbs_item_code": None,
        # Meat, camel.
        "qcl_item_code": "00001127",
        # Meat of camels, fresh or chilled.
        "scl_item_codes": ["00001127"],
    },
    # NOTE: SCL has no item for other camelids (llamas and alpacas); their supply is taken as their production.
    "other camelids": {
        "fbs_item_code": None,
        # Meat of other domestic camelids, fresh or chilled.
        "qcl_item_code": "00001158",
        "scl_item_codes": [],
    },
    "rabbits": {
        "fbs_item_code": None,
        # Meat, rabbit.
        "qcl_item_code": "00001141",
        # Meat of rabbits and hares, fresh or chilled.
        "scl_item_codes": ["00001141"],
    },
    "other rodents": {
        "fbs_item_code": None,
        # Meat of other domestic rodents, fresh or chilled.
        "qcl_item_code": "00001151",
        # Meat of other domestic rodents, fresh or chilled.
        "scl_item_codes": ["00001151"],
    },
}

# FBS item codes of meat.
FBS_MEAT_ITEM_CODES = sorted({info["fbs_item_code"] for info in ANIMALS.values() if info["fbs_item_code"]})

# Groups reported as sums of their animals (pigs is both an animal and an FBS item).
GROUPS = {
    "poultry": ["chickens", "ducks", "geese", "turkeys", "pigeons"],
    "all land animals": list(ANIMALS),
}

# FBS elements giving the meat supplied to a country, in tonnes, and the name of the resulting number of animals.
# "Domestic supply" is production + imports - exports - stock variation, and includes waste and non-food uses.
# "Food" is the part of that supply that reaches people.
FBS_ELEMENTS = {"005301": "killed_for_domestic_supply", "005142": "killed_for_food"}

# FBS element code for meat (or egg) production, in tonnes.
FBS_PRODUCTION = "005511"

# FBS item code of eggs (of all birds, mostly hens), including processed eggs converted back to eggs in their shell.
FBS_EGGS = "00002949"

# SCL element codes, in tonnes.
SCL_PRODUCTION, SCL_IMPORTS, SCL_EXPORTS, SCL_STOCK_VARIATION, SCL_FOOD = (
    "005510",
    "005610",
    "005910",
    "005071",
    "005141",
)

# QCL element codes for "Producing or slaughtered animals" (mammals and poultry have different codes assigned).
SLAUGHTERED_ANIMALS_ELEMENT_CODES = ["005320", "005321"]

# QCL element code for meat production, in tonnes.
PRODUCTION_ELEMENT_CODE = "005510"

# Countries with FBS data but no SCL data, which therefore have no estimates.
# NOTE: Remove countries from this list once SCL includes them.
COUNTRIES_WITHOUT_SCL = [
    "Burundi",
    "Central African Republic",
    "Somalia",
    "South Sudan",
    "Sudan (former)",
]

# Countries in FAOSTAT that have no population data.
COUNTRIES_WITHOUT_POPULATION = ["Sudan (former)"]


def prepare_animals_per_tonne(tb_qcl: Table) -> Table:
    """Number of animals killed, meat produced, and animals killed per tonne of meat, for each animal."""
    qcl_item_code_to_animal = {info["qcl_item_code"]: animal for animal, info in ANIMALS.items()}
    tb = tb_qcl[tb_qcl["item_code"].isin(qcl_item_code_to_animal)].reset_index(drop=True)
    tb["animal"] = tb["item_code"].map(qcl_item_code_to_animal)
    keys = ["country", "year", "animal"]
    tb = pr.merge(
        tb[tb["element_code"].isin(SLAUGHTERED_ANIMALS_ELEMENT_CODES)][keys + ["value"]].rename(
            columns={"value": "killed_in_country"}, errors="raise"
        ),
        tb[tb["element_code"] == PRODUCTION_ELEMENT_CODE][keys + ["value"]].rename(
            columns={"value": "production"}, errors="raise"
        ),
        on=keys,
        how="outer",
    )
    tb["animals_per_tonne"] = tb["killed_in_country"] / tb["production"].replace(0, float("nan"))

    return tb


def scale_to_qcl_production(tb: Table, production_column: str, qcl_production_column: str) -> Table:
    """Scale the supply (domestic supply and food) by QCL production / the production reported with that supply.

    FBS and SCL sometimes report a different meat production than QCL (e.g. Brazil's beef). Since the animals per
    tonne come from QCL, this keeps the share of production supplied to the country (from FBS or SCL) instead of the
    tonnes, so that animals killed for consumption = animals killed in the country * supplied / produced.
    """
    produced = (tb[production_column] > 0) & (tb[qcl_production_column] > 0)
    for column in FBS_ELEMENTS.values():
        tb.loc[produced, column] = (
            tb.loc[produced, column] * tb.loc[produced, qcl_production_column] / tb.loc[produced, production_column]
        )

    return tb


def warn_on_production_mismatch(tb_fbs: Table) -> None:
    # Soft signal: list where FBS and QCL disagree on the meat production of an FBS item in the latest year, since
    # there the estimates rest on FBS's share of production supplied to the country, and the two cannot both be right.
    latest = tb_fbs[
        (tb_fbs["year"] == tb_fbs["year"].max())
        & ~tb_fbs["country"].isin(paths.regions.regions_all)
        & ~tb_fbs["country"].str.contains("(FAO)", regex=False)
    ]
    ratio = latest["fbs_production"] / latest["qcl_production"]
    mismatched = latest[(latest["qcl_production"] > 1e4) & ~ratio.between(0.8, 1.25)]
    if len(mismatched) > 0:
        listed = ", ".join(f"{row.country} ({row.fbs_item})" for row in mismatched.itertuples())
        log.warning(f"FBS and QCL meat production differ by over 25% in {latest['year'].max()}: {listed}")


def prepare_scl_supply(tb_scl: Table, tb_rates: Table) -> Table:
    """Tonnes of meat of each animal supplied to each country (domestic supply and food), according to SCL."""
    scl_item_code_to_animal = {
        item_code: animal for animal, info in ANIMALS.items() for item_code in info["scl_item_codes"]
    }
    tb = tb_scl[tb_scl["item_code"].isin(scl_item_code_to_animal)].reset_index(drop=True)
    tb["animal"] = tb["item_code"].map(scl_item_code_to_animal)
    keys = ["country", "year", "animal"]
    # Domestic supply is production + imports - exports - stock variation (as in FBS).
    signs = {SCL_PRODUCTION: 1, SCL_IMPORTS: 1, SCL_EXPORTS: -1, SCL_STOCK_VARIATION: -1}
    tb_supply = tb[tb["element_code"].isin(signs)].reset_index(drop=True)
    tb_supply["value"] = tb_supply["value"] * tb_supply["element_code"].map(signs)
    tb_supply = tb_supply.groupby(keys, observed=True, as_index=False).agg({"value": "sum"})
    tb_food = tb[tb["element_code"] == SCL_FOOD].groupby(keys, observed=True, as_index=False).agg({"value": "sum"})
    tb_production = (
        tb[tb["element_code"] == SCL_PRODUCTION].groupby(keys, observed=True, as_index=False).agg({"value": "sum"})
    )
    tb = pr.merge(
        tb_supply.rename(columns={"value": "killed_for_domestic_supply"}, errors="raise"),
        tb_food.rename(columns={"value": "killed_for_food"}, errors="raise"),
        on=keys,
        how="outer",
    )
    tb = pr.merge(tb, tb_production.rename(columns={"value": "scl_production"}, errors="raise"), on=keys, how="left")
    tb = pr.merge(
        tb, tb_rates[keys + ["production"]].rename(columns={"production": "qcl_production"}), on=keys, how="left"
    )
    tb = scale_to_qcl_production(tb=tb, production_column="scl_production", qcl_production_column="qcl_production")
    tb = tb.drop(columns=["scl_production", "qcl_production"], errors="raise")

    # Where SCL covers a country-year but has no data on an animal (e.g. rabbits in North Korea, or other camelids,
    # which have no SCL item), the supply of that animal is its production (QCL), with no trade.
    tb_production = pr.merge(
        tb_rates[["country", "year", "animal", "production"]].dropna(),
        tb_scl[["country", "year"]].drop_duplicates(),
        on=["country", "year"],
        how="inner",
    )
    tb_production = pr.merge(tb_production, tb[keys], on=keys, how="left", indicator=True)
    tb_production = (
        tb_production[tb_production["_merge"] == "left_only"].drop(columns=["_merge"]).reset_index(drop=True)
    )
    tb_production["killed_for_domestic_supply"] = tb_production["production"]
    tb_production["killed_for_food"] = tb_production["production"]
    tb = pr.concat([tb, tb_production.drop(columns=["production"])], ignore_index=True)

    # A negative supply means a country exported more than it produced and imported (e.g. by re-exporting meat from
    # stocks), so it supplied none of that meat to itself.
    for column in FBS_ELEMENTS.values():
        tb[column] = tb[column].clip(lower=0)

    return tb


def prepare_meat_supply(tb_fbsc: Table, tb_scl_supply: Table, tb_rates: Table) -> Table:
    """Tonnes of meat of each animal supplied to each country (domestic supply and food), from SCL's first year."""
    # Supply and production of each FBS item.
    elements = {**FBS_ELEMENTS, FBS_PRODUCTION: "fbs_production"}
    tb_fbs = tb_fbsc[
        tb_fbsc["item_code"].isin(FBS_MEAT_ITEM_CODES)
        & tb_fbsc["element_code"].isin(elements)
        & (tb_fbsc["year"] >= tb_scl_supply["year"].min())
    ].reset_index(drop=True)
    tb_fbs["fbs_item_code"] = tb_fbs["item_code"].astype(str)
    # The name of each FBS item is only used to list mismatches in production (see warn_on_production_mismatch).
    tb_fbs["fbs_item"] = tb_fbs["item"].astype(str)
    tb_fbs["element"] = tb_fbs["element_code"].map(elements)
    tb_fbs = tb_fbs.pivot(
        index=["country", "year", "fbs_item_code", "fbs_item"],
        columns="element",
        values="value",
        join_column_levels_with="_",
    )
    # A few country-years report a negative supply, because FAOSTAT's exports exceed production plus imports minus
    # stock variation. A negative supply cannot be turned into a number of animals.
    for column in FBS_ELEMENTS.values():
        tb_fbs.loc[tb_fbs[column] < 0, column] = float("nan")

    # Scale the supply of each FBS item by QCL production / FBS production (see scale_to_qcl_production).
    animal_to_fbs_item_code = {
        animal: info["fbs_item_code"] for animal, info in ANIMALS.items() if info["fbs_item_code"]
    }
    tb_qcl_production = tb_rates[tb_rates["animal"].isin(animal_to_fbs_item_code)].reset_index(drop=True)
    tb_qcl_production["fbs_item_code"] = tb_qcl_production["animal"].map(animal_to_fbs_item_code)
    tb_qcl_production = tb_qcl_production.groupby(
        ["country", "year", "fbs_item_code"], observed=True, as_index=False
    ).agg({"production": lambda values: values.sum(min_count=1)})
    tb_fbs = pr.merge(
        tb_fbs,
        tb_qcl_production.rename(columns={"production": "qcl_production"}),
        on=["country", "year", "fbs_item_code"],
        how="left",
    )
    warn_on_production_mismatch(tb_fbs=tb_fbs)
    tb_fbs = scale_to_qcl_production(
        tb=tb_fbs, production_column="fbs_production", qcl_production_column="qcl_production"
    )
    tb_fbs = tb_fbs.drop(columns=["fbs_item", "fbs_production", "qcl_production"], errors="raise")

    # Share of each animal in the domestic supply of its FBS item, according to SCL.
    tb_shares = tb_scl_supply[tb_scl_supply["animal"].isin(animal_to_fbs_item_code)][
        ["country", "year", "animal", "killed_for_domestic_supply"]
    ].reset_index(drop=True)
    tb_shares["fbs_item_code"] = tb_shares["animal"].map(animal_to_fbs_item_code)
    item_supply = tb_shares.groupby(["country", "year", "fbs_item_code"], observed=True)[
        "killed_for_domestic_supply"
    ].transform("sum")
    tb_shares["share"] = tb_shares["killed_for_domestic_supply"] / item_supply.replace(0, float("nan"))

    # Split the supply of each FBS item into its animals.
    tb = pr.merge(
        tb_shares[["country", "year", "animal", "fbs_item_code", "share"]],
        tb_fbs,
        on=["country", "year", "fbs_item_code"],
        how="inner",
    )
    for column in FBS_ELEMENTS.values():
        tb[column] = tb[column] * tb["share"]
    tb = tb.drop(columns=["fbs_item_code", "share"], errors="raise")

    # Animals with no FBS item take their supply from SCL directly.
    tb_others = tb_scl_supply[~tb_scl_supply["animal"].isin(animal_to_fbs_item_code)].reset_index(drop=True)
    tb = pr.concat([tb, tb_others], ignore_index=True)

    return tb


def prepare_chickens_killed_for_eggs(tb_fbsc: Table, tb_eggs: Table, first_year: int) -> Table:
    """Chickens killed in egg production, for each country's own consumption of eggs, from the first year of meat.

    As for meat, chickens killed for consumption = chickens killed in the country * (eggs supplied / eggs produced).
    Eggs of a country that produces none are converted at the world's number of chickens killed per tonne of eggs.
    """
    # Eggs supplied and produced, from FBS.
    elements = {**FBS_ELEMENTS, FBS_PRODUCTION: "production"}
    tb = tb_fbsc[
        (tb_fbsc["item_code"] == FBS_EGGS) & tb_fbsc["element_code"].isin(elements) & (tb_fbsc["year"] >= first_year)
    ].reset_index(drop=True)
    tb["element"] = tb["element_code"].map(elements)
    tb["country"] = tb["country"].astype(str)
    tb = tb.pivot(index=["country", "year"], columns="element", values="value", join_column_levels_with="_")
    # As for meat, a negative supply cannot be turned into a number of animals.
    for column in FBS_ELEMENTS.values():
        tb.loc[tb[column] < 0, column] = float("nan")

    # Chickens killed in egg production in each country.
    tb = pr.merge(
        tb,
        tb_eggs[tb_eggs["year"] >= first_year][["country", "year", "chickens_killed"]].rename(
            columns={"chickens_killed": "killed_in_country"}, errors="raise"
        ),
        on=["country", "year"],
        how="outer",
    )

    # Keep only countries (aggregates are built later as sums of countries).
    tb = tb[~tb["country"].isin(paths.regions.regions_all) & ~tb["country"].str.contains("(FAO)", regex=False)]
    tb = tb.reset_index(drop=True)

    # Chickens killed per tonne of eggs produced, in each country and in the world.
    tb["chickens_per_tonne"] = tb["killed_in_country"] / tb["production"].replace(0, float("nan"))
    informed = tb.dropna(subset=["chickens_per_tonne"])
    world = informed.groupby("year", as_index=False).agg({"killed_in_country": "sum", "production": "sum"})
    world["world_chickens_per_tonne"] = world["killed_in_country"] / world["production"]
    tb = pr.merge(tb, world[["year", "world_chickens_per_tonne"]], on="year", how="left")
    tb["chickens_per_tonne"] = tb["chickens_per_tonne"].fillna(tb["world_chickens_per_tonne"])
    for column in FBS_ELEMENTS.values():
        tb[column] = tb[column] * tb["chickens_per_tonne"]

    tb = tb.dropna(how="all", subset=["killed_in_country"] + list(FBS_ELEMENTS.values())).reset_index(drop=True)

    return tb[["country", "year", "killed_in_country"] + list(FBS_ELEMENTS.values())]


def sanity_check_chickens_killed_for_eggs(tb: Table) -> None:
    error = "Negative numbers of chickens killed for eggs."
    assert (tb[list(FBS_ELEMENTS.values())].fillna(0) >= 0).all().all(), error

    # The chickens killed for the consumption of all countries should roughly match those killed in the same countries
    # (as for meat, see sanity_check_outputs).
    covered = tb.dropna(subset=["killed_for_domestic_supply", "killed_in_country"])
    compared = covered.groupby("year", as_index=False).agg(
        {"killed_for_domestic_supply": "sum", "killed_in_country": "sum"}
    )
    ratio = compared["killed_for_domestic_supply"] / compared["killed_in_country"]
    error = "Chickens killed for the consumption of eggs differ from those killed in the same countries by over 20%."
    assert ratio.between(0.8, 1.2).all(), error


def sanity_check_inputs(tb_fbsc: Table, tb_scl: Table, tb_qcl: Table) -> None:
    tb_meat = tb_fbsc[tb_fbsc["item_code"].isin(FBS_MEAT_ITEM_CODES) & tb_fbsc["element_code"].isin(FBS_ELEMENTS)]
    assert set(tb_meat["unit"]) == {"tonnes"}, "Unexpected units in FAOSTAT FBS meat supply."
    tb_eggs = tb_fbsc[
        (tb_fbsc["item_code"] == FBS_EGGS) & tb_fbsc["element_code"].isin([*FBS_ELEMENTS, FBS_PRODUCTION])
    ]
    assert set(tb_eggs["unit"]) == {"tonnes"}, "Unexpected units in FAOSTAT FBS egg supply or production."
    scl_item_codes = {item_code for info in ANIMALS.values() for item_code in info["scl_item_codes"]}
    error = f"SCL items not found: {scl_item_codes - set(tb_scl['item_code'])}"
    assert scl_item_codes <= set(tb_scl["item_code"]), error
    error = "Unexpected units in SCL."
    assert set(
        tb_scl[tb_scl["item_code"].isin(scl_item_codes) & tb_scl["element_code"].isin([SCL_PRODUCTION, SCL_FOOD])][
            "unit"
        ]
    ) == {"Tonnes"}, error
    qcl_item_codes = {info["qcl_item_code"] for info in ANIMALS.values()}
    error = f"QCL items not found: {qcl_item_codes - set(tb_qcl['item_code'])}"
    assert qcl_item_codes <= set(tb_qcl["item_code"]), error

    # Countries with FBS meat supply but no SCL data have no estimates, so they must be known.
    first_year = tb_scl["year"].min()
    fbs_countries = set(
        tb_fbsc[
            (tb_fbsc["year"] >= first_year)
            & tb_fbsc["item_code"].isin(FBS_MEAT_ITEM_CODES)
            & (tb_fbsc["element_code"] == "005301")
        ]["country"]
    )
    fbs_countries = {c for c in fbs_countries if c not in paths.regions.regions_all and "(FAO)" not in c}
    missing = fbs_countries - set(tb_scl["country"])
    error = f"Countries with FBS but no SCL data have changed: {sorted(missing ^ set(COUNTRIES_WITHOUT_SCL))}"
    assert missing == set(COUNTRIES_WITHOUT_SCL), error


def sanity_check_outputs(tb: Table, tb_rates: Table) -> None:
    # A world number of animals per tonne outside these ranges (in kg of meat per animal) would mean the method is
    # broken.
    expected_carcass_weight_ranges = {
        "cattle": (100, 400),
        "sheep": (8, 35),
        "goats": (8, 35),
        "pigs": (50, 130),
        "chickens": (0.8, 3),
    }
    world = tb_rates[tb_rates["country"] == "World"]
    assert len(world) > 0, "FAOSTAT QCL no longer includes a World aggregate."
    for animal, (minimum, maximum) in expected_carcass_weight_ranges.items():
        weights = 1000 / world[world["animal"] == animal]["animals_per_tonne"].dropna()
        error = f"World carcass weight for {animal} is outside {minimum}-{maximum} kg."
        assert weights.between(minimum, maximum).all(), error

    error = "Negative numbers of animals killed."
    assert (tb[list(FBS_ELEMENTS.values())].fillna(0) >= 0).all().all(), error

    # Main correctness check: for each animal, the animals killed for the consumption of all countries should roughly
    # match the animals killed in those same countries. They differ by stock changes, FBS residuals, and processed
    # meat of unknown species. Only countries with estimates in a given year are compared (e.g. FBS stop covering North
    # Korea in 2018, while QCL keeps counting its animals).
    covered = tb.groupby(["country", "year"], observed=True)["killed_for_domestic_supply"].transform("count") > 0
    compared = (
        tb[covered]
        .groupby(["year", "animal"], observed=True, as_index=False)
        .agg(
            {
                "killed_for_domestic_supply": lambda values: values.sum(min_count=1),
                "killed_in_country": lambda values: values.sum(min_count=1),
            }
        )
        .dropna()
    )
    # Only animals with at least 10 million killed a year (others are too few for a stable comparison).
    compared = compared[compared["killed_in_country"] > 1e7].reset_index(drop=True)
    compared["ratio"] = compared["killed_for_domestic_supply"] / compared["killed_in_country"]
    outliers = compared[~compared["ratio"].between(0.8, 1.2)]
    # NOTE: Known outliers, in the FAOSTAT release of 2026-11-23.
    known_outliers = {("buffaloes", 2012), ("buffaloes", 2013), ("pigeons", 2010)}
    outliers = outliers[
        [(animal, year) not in known_outliers for animal, year in zip(outliers["animal"], outliers["year"])]
    ]
    error = f"Animals killed for consumption differ from those killed in the same countries by over 20%:\n{outliers}"
    assert outliers.empty, error


def run() -> None:
    #
    # Load inputs.
    #
    # NOTE: FAOSTAT tables are large; keep their categoricals, or the staging server runs out of memory.
    tb_fbsc = paths.load_dataset("faostat_fbsc").read("faostat_fbsc", safe_types=False)
    tb_qcl = paths.load_dataset("faostat_qcl").read("faostat_qcl", safe_types=False)
    tb_scl = paths.load_dataset("faostat_scl").read("faostat_scl", safe_types=False)
    tb_eggs = paths.load_dataset("chickens_killed_for_eggs").read("chickens_killed_for_eggs")

    #
    # Process data.
    #
    sanity_check_inputs(tb_fbsc=tb_fbsc, tb_scl=tb_scl, tb_qcl=tb_qcl)

    # Animals killed per tonne of meat, and meat of each animal supplied to each country.
    tb_rates = prepare_animals_per_tonne(tb_qcl=tb_qcl)
    tb_scl_supply = prepare_scl_supply(tb_scl=tb_scl, tb_rates=tb_rates)
    tb = prepare_meat_supply(tb_fbsc=tb_fbsc, tb_scl_supply=tb_scl_supply, tb_rates=tb_rates)

    # Meat of an animal that a country does not produce itself is converted at the world's number of animals per tonne.
    world_rates = tb_rates[tb_rates["country"] == "World"][["year", "animal", "animals_per_tonne"]].rename(
        columns={"animals_per_tonne": "world_animals_per_tonne"}, errors="raise"
    )
    tb = pr.merge(
        tb, tb_rates[["country", "year", "animal", "animals_per_tonne"]], on=["country", "year", "animal"], how="left"
    )
    tb = pr.merge(tb, world_rates, on=["year", "animal"], how="left")
    uses_world_rate = tb["animals_per_tonne"].isna()
    tb["animals_per_tonne"] = tb["animals_per_tonne"].fillna(tb["world_animals_per_tonne"])
    for column in FBS_ELEMENTS.values():
        tb[column] = tb[column] * tb["animals_per_tonne"]
    tb = tb.drop(columns=["animals_per_tonne", "world_animals_per_tonne"], errors="raise")

    # Canary: if a future FAOSTAT release stopped publishing slaughter counts, most animals would quietly be
    # converted at the world rate and nothing else in this step would notice.
    share_world_rate = (
        tb.loc[uses_world_rate, "killed_for_domestic_supply"].sum() / tb["killed_for_domestic_supply"].sum()
    )
    error = f"{share_world_rate:.1%} of animals are converted at the world rate; FAOSTAT coverage may have changed."
    assert share_world_rate <= 0.05, error

    # Add the animals killed in each country (for all years, not only those with estimates).
    tb = pr.merge(
        tb_rates[["country", "year", "animal", "killed_in_country", "production"]],
        tb,
        on=["country", "year", "animal"],
        how="outer",
    )

    # FAOSTAT already includes aggregates (OWID regions, and FAO's own). Keep only countries, and build our own
    # aggregates as sums of member countries, so that a region's total is the sum of what its members consume.
    tb_countries = tb[
        ~tb["country"].isin(paths.regions.regions_all) & ~tb["country"].str.contains("(FAO)", regex=False)
    ].reset_index(drop=True)
    sanity_check_outputs(tb=tb_countries, tb_rates=tb_rates)
    tb = tb_countries

    # Add groups of animals, as sums of their animals.
    # NOTE: A country's number of animals killed in a group is left empty if any of its animals producing meat has
    # no slaughter count (Estonia reports 23,000 tonnes of chicken meat but no chicken slaughter count), since a
    # partial sum understates the group. Estimates sum the animals that are informed.
    tb["incomplete"] = tb["killed_in_country"].isna() & (tb["production"].fillna(0) > 0)
    tb = tb.drop(columns=["production"], errors="raise")
    metrics = ["killed_in_country"] + list(FBS_ELEMENTS.values())
    tb_groups = []
    for group, animals in GROUPS.items():
        tb_group = (
            tb[tb["animal"].isin(animals)]
            .groupby(["country", "year"], observed=True, as_index=False)
            .agg({**{metric: lambda values: values.sum(min_count=1) for metric in metrics}, "incomplete": "any"})
        )
        tb_group.loc[tb_group["incomplete"], "killed_in_country"] = float("nan")
        tb_group["animal"] = group
        tb_groups.append(tb_group)
    tb = pr.concat([tb, *tb_groups], ignore_index=True).drop(columns=["incomplete"], errors="raise")
    tb = tb.dropna(how="all", subset=metrics).reset_index(drop=True)

    # NOTE: Require at least one informed country per year, otherwise a year that FBS has not published yet would
    # sum to a hard zero and the curves would plunge in the final year.
    tb = paths.regions.add_aggregates(
        tb=tb, regions=REGIONS, index_columns=["country", "year", "animal"], min_num_values_per_year=1
    )
    tb = paths.regions.add_per_capita(
        tb=tb,
        regions=REGIONS,
        index_columns=["country", "year", "animal"],
        expected_countries_without_population=COUNTRIES_WITHOUT_POPULATION,
    )
    tb = tb.format(keys=["country", "year", "animal"], short_name=paths.short_name)

    # Chickens killed in egg production, for each country's own consumption of eggs (in a table of their own, so that
    # their sources are not mixed with those of meat).
    tb_eggs = prepare_chickens_killed_for_eggs(tb_fbsc=tb_fbsc, tb_eggs=tb_eggs, first_year=tb_scl["year"].min())
    sanity_check_chickens_killed_for_eggs(tb=tb_eggs)
    tb_eggs = paths.regions.add_aggregates(
        tb=tb_eggs, regions=REGIONS, index_columns=["country", "year"], min_num_values_per_year=1
    )
    tb_eggs = paths.regions.add_per_capita(
        tb=tb_eggs,
        regions=REGIONS,
        index_columns=["country", "year"],
        expected_countries_without_population=COUNTRIES_WITHOUT_POPULATION,
    )
    tb_eggs = tb_eggs.format(keys=["country", "year"], short_name="chickens_killed_for_eggs")

    #
    # Save outputs.
    #
    paths.create_dataset(tables=[tb, tb_eggs]).save()
