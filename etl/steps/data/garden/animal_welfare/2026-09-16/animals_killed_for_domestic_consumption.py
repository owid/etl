"""Estimate the number of land animals killed to supply each country's own consumption of meat, for each animal.

Our other indicators (animal_welfare/*/animals_used_for_food) count animals where they are killed. That attributes
exported meat to the exporting country, so big exporters look worse than their diets warrant, and big importers look
better. Here we instead attribute animals to the country that consumes the meat, for each animal. A country that
produces at least as much meat as it is supplied with gets:

    animals killed for consumption = animals killed in the country * (meat supplied / meat produced)

A country supplied with more meat than it produces gets all the animals killed in the country, plus its net imports
times the number of animals killed per tonne of the meat that countries export. A country that produces the meat (in
SCL) but has no number of animals killed per tonne (QCL lacks its animals killed or its meat produced, e.g. because
Eurostat keeps them confidential) gets no estimate, rather than a made-up one.

All quantities come from FAOSTAT:
- The animals killed come from QCL.
- The meat supplied and produced come from the Food Balances (FBS), which report groups of animals (e.g. poultry).
  Each group is split into its animals (e.g. chickens and turkeys) in proportion to their supply in the Supply
  Utilization Accounts (SCL), which start in 2010.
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

from etl.data_helpers import geo
from etl.helpers import PathFinder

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

# FBS item code of eggs.
FBS_EGGS = "00002949"

# FBS element codes of the domestic supply and the production of meat (or eggs), in tonnes.
# The domestic supply is production + imports - exports - stock variation, and includes waste and non-food uses.
FBS_DOMESTIC_SUPPLY = "005301"
FBS_PRODUCTION = "005511"
FBS_EXPORTS = "005911"

# SCL element codes, in tonnes.
SCL_PRODUCTION = "005510"
SCL_IMPORTS = "005610"
SCL_EXPORTS = "005910"
SCL_STOCK_VARIATION = "005071"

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


def scale_to_qcl_production(tb: Table, production_column: str) -> Table:
    """Scale the meat supplied by QCL production / the production reported with that supply.

    FBS and SCL sometimes report a different meat production than QCL (e.g. Brazil's beef). Since the animals per
    tonne come from QCL, this keeps the share of production supplied to the country (from FBS or SCL) instead of the
    tonnes, so that animals killed for consumption = animals killed in the country * supplied / produced.
    """
    produced = (tb[production_column] > 0) & (tb["qcl_production"] > 0)
    # The scale is kept to turn supply beyond production back into the tonnes reported with the supply.
    tb["qcl_scale"] = 1.0
    tb.loc[produced, "qcl_scale"] = tb.loc[produced, "qcl_production"] / tb.loc[produced, production_column]
    tb.loc[produced, "supply"] = tb.loc[produced, "supply"] * tb.loc[produced, "qcl_scale"]

    return tb


def prepare_scl_supply(tb_scl: Table, tb_rates: Table) -> Table:
    """Tonnes of meat of each animal supplied to each country, according to SCL."""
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
    tb_production = (
        tb[tb["element_code"] == SCL_PRODUCTION].groupby(keys, observed=True, as_index=False).agg({"value": "sum"})
    )
    tb = pr.merge(
        tb_supply.rename(columns={"value": "supply"}, errors="raise"),
        tb_production.rename(columns={"value": "scl_production"}, errors="raise"),
        on=keys,
        how="left",
    )
    tb = pr.merge(
        tb, tb_rates[keys + ["production"]].rename(columns={"production": "qcl_production"}), on=keys, how="left"
    )
    tb = scale_to_qcl_production(tb=tb, production_column="scl_production")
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
    tb = pr.concat([tb, tb_production.rename(columns={"production": "supply"}, errors="raise")], ignore_index=True)

    # A negative supply means a country exported more than it produced and imported (e.g. by re-exporting meat from
    # stocks), so it supplied none of that meat to itself.
    tb["supply"] = tb["supply"].clip(lower=0)

    return tb


def prepare_scl_production_and_exports(tb_scl: Table) -> Table:
    """Tonnes of meat of each animal produced and exported by each country, according to SCL."""
    scl_item_code_to_animal = {
        item_code: animal for animal, info in ANIMALS.items() for item_code in info["scl_item_codes"]
    }
    elements = {SCL_PRODUCTION: "scl_production", SCL_EXPORTS: "exports"}
    tb = tb_scl[tb_scl["item_code"].isin(scl_item_code_to_animal) & tb_scl["element_code"].isin(elements)].reset_index(
        drop=True
    )
    tb["animal"] = tb["item_code"].map(scl_item_code_to_animal)
    tb["element"] = tb["element_code"].map(elements)
    tb = tb.groupby(["country", "year", "animal", "element"], observed=True, as_index=False).agg({"value": "sum"})

    return tb.pivot(index=["country", "year", "animal"], columns="element", values="value", join_column_levels_with="_")


def prepare_meat_supply(tb_fbsc: Table, tb_scl_supply: Table, tb_rates: Table) -> Table:
    """Tonnes of meat of each animal supplied to each country, from SCL's first year."""
    # Supply and production of each FBS item.
    elements = {FBS_DOMESTIC_SUPPLY: "supply", FBS_PRODUCTION: "fbs_production"}
    tb_fbs = tb_fbsc[
        tb_fbsc["item_code"].isin(FBS_MEAT_ITEM_CODES)
        & tb_fbsc["element_code"].isin(elements)
        & (tb_fbsc["year"] >= tb_scl_supply["year"].min())
    ].reset_index(drop=True)
    tb_fbs["fbs_item_code"] = tb_fbs["item_code"].astype(str)
    tb_fbs["element"] = tb_fbs["element_code"].map(elements)
    tb_fbs = tb_fbs.pivot(
        index=["country", "year", "fbs_item_code"], columns="element", values="value", join_column_levels_with="_"
    )
    # A few country-years report a negative supply, because FAOSTAT's exports exceed production plus imports minus
    # stock variation. A negative supply cannot be turned into a number of animals.
    tb_fbs.loc[tb_fbs["supply"] < 0, "supply"] = float("nan")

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
    tb_fbs = scale_to_qcl_production(tb=tb_fbs, production_column="fbs_production")
    tb_fbs = tb_fbs.drop(columns=["fbs_production", "qcl_production"], errors="raise")

    # Share of each animal in the supply of its FBS item, according to SCL.
    tb_shares = tb_scl_supply[tb_scl_supply["animal"].isin(animal_to_fbs_item_code)].reset_index(drop=True)
    tb_shares["fbs_item_code"] = tb_shares["animal"].map(animal_to_fbs_item_code)
    item_supply = tb_shares.groupby(["country", "year", "fbs_item_code"], observed=True)["supply"].transform("sum")
    tb_shares["share"] = tb_shares["supply"] / item_supply.replace(0, float("nan"))

    # Split the supply of each FBS item into its animals.
    tb = pr.merge(
        tb_shares[["country", "year", "animal", "fbs_item_code", "share"]],
        tb_fbs,
        on=["country", "year", "fbs_item_code"],
        how="inner",
    )
    tb["supply"] = tb["supply"] * tb["share"]
    tb = tb.drop(columns=["fbs_item_code", "share"], errors="raise")

    # Animals with no FBS item take their supply from SCL directly.
    tb_others = tb_scl_supply[~tb_scl_supply["animal"].isin(animal_to_fbs_item_code)].reset_index(drop=True)
    tb = pr.concat([tb, tb_others], ignore_index=True)

    return tb


def prepare_chickens_killed_for_eggs(tb_fbsc: Table, tb_eggs: Table, first_year: int) -> Table:
    """Chickens killed in egg production, for each country's own consumption of eggs, from the first year of meat.

    As for meat, eggs that a country produces are converted at its own number of chickens killed per tonne of eggs (or
    the world's, if it has no count of chickens killed), and eggs it imports beyond its production are converted at the
    number of chickens killed per tonne of the eggs that countries export.
    """
    # Eggs supplied, produced, and exported, from FBS.
    elements = {FBS_DOMESTIC_SUPPLY: "supply", FBS_PRODUCTION: "production", FBS_EXPORTS: "exports"}
    tb = tb_fbsc[
        (tb_fbsc["item_code"] == FBS_EGGS) & tb_fbsc["element_code"].isin(elements) & (tb_fbsc["year"] >= first_year)
    ].reset_index(drop=True)
    tb["element"] = tb["element_code"].map(elements)
    tb["country"] = tb["country"].astype(str)
    tb = tb.pivot(index=["country", "year"], columns="element", values="value", join_column_levels_with="_")
    # As for meat, a negative supply cannot be turned into a number of animals.
    tb.loc[tb["supply"] < 0, "supply"] = float("nan")

    # Chickens killed in egg production in each country.
    tb = pr.merge(
        tb,
        tb_eggs[["country", "year", "chickens_killed"]].rename(
            columns={"chickens_killed": "killed_in_country"}, errors="raise"
        ),
        on=["country", "year"],
        how="left",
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
    tb["production"] = tb["production"].fillna(0)
    tb["net_imports"] = (tb["supply"] - tb["production"]).clip(lower=0)

    # Chickens killed per tonne of the eggs that countries export, weighted by how many eggs each exports.
    tb["chickens_exported"] = tb["exports"] * tb["chickens_per_tonne"]
    exports = tb.groupby("year", as_index=False).agg({"chickens_exported": "sum", "exports": "sum"})
    exports["exported_chickens_per_tonne"] = exports["chickens_exported"] / exports["exports"]
    tb = pr.merge(tb, exports[["year", "exported_chickens_per_tonne"]], on="year", how="left")
    killed_for_own_production = (tb["supply"] - tb["net_imports"]) * tb["chickens_per_tonne"]
    killed_for_imports = tb["net_imports"] * tb["exported_chickens_per_tonne"]
    tb["killed_for_domestic_supply"] = killed_for_own_production + killed_for_imports
    tb = tb.dropna(subset=["killed_for_domestic_supply"]).reset_index(drop=True)

    return tb[["country", "year", "killed_in_country", "killed_for_domestic_supply"]]


def sanity_check_chickens_killed_for_eggs(tb: Table) -> None:
    error = "Negative numbers of chickens killed for eggs."
    assert (tb["killed_for_domestic_supply"] >= 0).all(), error

    # The chickens killed for the consumption of all countries should roughly match those killed in the same countries
    # (as for meat, see sanity_check_outputs).
    covered = tb.dropna(subset=["killed_in_country"])
    compared = covered.groupby("year", as_index=False).agg(
        {"killed_for_domestic_supply": "sum", "killed_in_country": "sum"}
    )
    ratio = compared["killed_for_domestic_supply"] / compared["killed_in_country"]
    error = "Chickens killed for the consumption of eggs differ from those killed in the same countries by over 20%."
    assert ratio.between(0.8, 1.2).all(), error


def sanity_check_inputs(tb_fbsc: Table, tb_scl: Table, tb_qcl: Table) -> None:
    tb_fbs = tb_fbsc[
        tb_fbsc["item_code"].isin([*FBS_MEAT_ITEM_CODES, FBS_EGGS])
        & tb_fbsc["element_code"].isin([FBS_DOMESTIC_SUPPLY, FBS_PRODUCTION, FBS_EXPORTS])
    ]
    assert set(tb_fbs["unit"]) == {"tonnes"}, "Unexpected units in FBS."
    assert set(tb_fbs["item_code"]) == {*FBS_MEAT_ITEM_CODES, FBS_EGGS}, "FBS items not found."
    scl_item_codes = {item_code for info in ANIMALS.values() for item_code in info["scl_item_codes"]}
    error = f"SCL items not found: {scl_item_codes - set(tb_scl['item_code'])}"
    assert scl_item_codes <= set(tb_scl["item_code"]), error
    scl_element_codes = [SCL_PRODUCTION, SCL_IMPORTS, SCL_EXPORTS, SCL_STOCK_VARIATION]
    tb_scl_meat = tb_scl[tb_scl["item_code"].isin(scl_item_codes) & tb_scl["element_code"].isin(scl_element_codes)]
    assert set(tb_scl_meat["unit"]) == {"Tonnes"}, "Unexpected units in SCL."
    qcl_item_codes = {info["qcl_item_code"] for info in ANIMALS.values()}
    error = f"QCL items not found: {qcl_item_codes - set(tb_qcl['item_code'])}"
    assert qcl_item_codes <= set(tb_qcl["item_code"]), error

    # Countries with FBS meat supply but no SCL data have no estimates, so they must be known.
    first_year = tb_scl["year"].min()
    fbs_countries = set(
        tb_fbsc[
            (tb_fbsc["year"] >= first_year)
            & tb_fbsc["item_code"].isin(FBS_MEAT_ITEM_CODES)
            & (tb_fbsc["element_code"] == FBS_DOMESTIC_SUPPLY)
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
    assert (tb["killed_for_domestic_supply"] >= 0).all(), error

    # Main correctness check: for each animal, the animals killed for the consumption of all countries should roughly
    # match the animals killed in those same countries. They differ by stock changes, FBS residuals, and processed
    # meat of unknown species. Only countries with estimates in a given year are compared (e.g. FBS stop covering North
    # Korea in 2018, while QCL keeps counting its animals).
    keys = ["country", "year", "animal"]
    compared = pr.merge(tb_rates[keys + ["killed_in_country"]], tb, on=keys, how="outer")
    covered = compared.groupby(["country", "year"], observed=True)["killed_for_domestic_supply"].transform("count") > 0
    compared = (
        compared[covered]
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
    # NOTE: Known outliers, in the FAOSTAT release of 2026-11-23, where net exports and net imports of the meat do not
    # match (e.g. buffalo meat in 2013: 3.5 million tonnes of net exports, 0.5 million tonnes of net imports).
    known_outliers = {
        "buffaloes": [2010, 2011, 2012, 2013, 2014],
        "pigeons": [2010, 2011, 2012, 2013, 2014, 2015, 2016, 2017],
    }
    outliers = outliers[
        [year not in known_outliers.get(animal, []) for animal, year in zip(outliers["animal"], outliers["year"])]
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

    # FAOSTAT already includes aggregates (OWID regions, and FAO's own). Keep only countries, and build our own
    # aggregates as sums of member countries, so that a region's total is the sum of what its members consume.
    tb = tb[~tb["country"].isin(paths.regions.regions_all) & ~tb["country"].str.contains("(FAO)", regex=False)]
    tb = tb.reset_index(drop=True)

    # Convert the meat supplied into animals. Meat that a country produces is converted at its own number of animals
    # per tonne. Meat it imports beyond its production is converted at the number of animals per tonne of the meat that
    # countries export. A country-year with no production in QCL counts all its meat as imported.
    world_rates = tb_rates[tb_rates["country"] == "World"][["year", "animal", "animals_per_tonne"]].rename(
        columns={"animals_per_tonne": "world_animals_per_tonne"}, errors="raise"
    )
    tb = pr.merge(
        tb,
        tb_rates[["country", "year", "animal", "animals_per_tonne", "production"]],
        on=["country", "year", "animal"],
        how="left",
    )
    tb = pr.merge(tb, world_rates, on=["year", "animal"], how="left")
    tb = pr.merge(tb, prepare_scl_production_and_exports(tb_scl=tb_scl), on=["country", "year", "animal"], how="left")
    lacks_animals_per_tonne = tb["animals_per_tonne"].isna()
    tb["animals_per_tonne"] = tb["animals_per_tonne"].fillna(tb["world_animals_per_tonne"])
    tb["production"] = tb["production"].fillna(0)
    # The supply was scaled to QCL production (see scale_to_qcl_production), so supply beyond production is scaled
    # back into the tonnes reported with the supply. Rows with no scale were not scaled.
    tb["net_imports"] = (tb["supply"] - tb["production"]).clip(lower=0) / tb["qcl_scale"].fillna(1)

    # Animals per tonne of the meat that countries export, weighted by how much meat each exports.
    tb["animals_exported"] = tb["exports"] * tb["animals_per_tonne"]
    tb_exports = tb.groupby(["year", "animal"], observed=True, as_index=False).agg(
        {"animals_exported": "sum", "exports": "sum"}
    )
    tb_exports["exported_animals_per_tonne"] = tb_exports["animals_exported"] / tb_exports["exports"]
    tb = pr.merge(tb, tb_exports[["year", "animal", "exported_animals_per_tonne"]], on=["year", "animal"], how="left")
    tb["exported_animals_per_tonne"] = tb["exported_animals_per_tonne"].fillna(tb["world_animals_per_tonne"])
    killed_for_own_production = tb["supply"].clip(upper=tb["production"]) * tb["animals_per_tonne"]
    killed_for_imports = tb["net_imports"] * tb["exported_animals_per_tonne"]
    tb["killed_for_domestic_supply"] = killed_for_own_production + killed_for_imports

    # Canary: if a future FAOSTAT release stopped publishing slaughter counts, most countries would quietly be left
    # without estimates (see below) and nothing else in this step would notice.
    share_lacking = (
        tb.loc[lacks_animals_per_tonne, "killed_for_domestic_supply"].sum() / tb["killed_for_domestic_supply"].sum()
    )
    error = f"{share_lacking:.1%} of animals are in countries without animals per tonne; FAOSTAT coverage changed?"
    assert share_lacking <= 0.05, error

    # A country that produces the meat (in SCL) but has no number of animals per tonne (QCL lacks its animals killed or
    # its meat produced, e.g. because Eurostat keeps them confidential) gets no estimate, rather than a made-up one.
    tb.loc[lacks_animals_per_tonne & (tb["scl_production"] > 0), "killed_for_domestic_supply"] = float("nan")

    tb = tb[["country", "year", "animal", "killed_for_domestic_supply"]].dropna().reset_index(drop=True)
    sanity_check_outputs(tb=tb, tb_rates=tb_rates)

    # Add land animals, as the sum of all animals.
    tb_all = tb.groupby(["country", "year"], observed=True, as_index=False).agg({"killed_for_domestic_supply": "sum"})
    tb = pr.concat([tb, tb_all.assign(**{"animal": "land animals"})], ignore_index=True)

    # Add regions (as sums of their countries), and values per person.
    tb = paths.regions.add_aggregates(tb=tb, regions=REGIONS, index_columns=["country", "year", "animal"])
    tb = paths.regions.add_per_capita(tb=tb, regions=REGIONS, index_columns=["country", "year", "animal"])
    tb = tb.format(keys=["country", "year", "animal"], short_name=paths.short_name)

    # Chickens killed in egg production, for each country's own consumption of eggs (in a table of their own, so that
    # their sources are not mixed with those of meat).
    tb_eggs = prepare_chickens_killed_for_eggs(tb_fbsc=tb_fbsc, tb_eggs=tb_eggs, first_year=tb_scl["year"].min())
    sanity_check_chickens_killed_for_eggs(tb=tb_eggs)
    tb_eggs = tb_eggs.drop(columns=["killed_in_country"], errors="raise")
    tb_eggs = paths.regions.add_aggregates(tb=tb_eggs, regions=REGIONS, index_columns=["country", "year"])
    # NOTE: Sudan (former) has no population data.
    tb_eggs = paths.regions.add_per_capita(
        tb=tb_eggs,
        regions=REGIONS,
        index_columns=["country", "year"],
        expected_countries_without_population=["Sudan (former)"],
    )
    tb_eggs = tb_eggs.format(keys=["country", "year"], short_name="chickens_killed_for_eggs")

    #
    # Save outputs.
    #
    paths.create_dataset(tables=[tb, tb_eggs]).save()
