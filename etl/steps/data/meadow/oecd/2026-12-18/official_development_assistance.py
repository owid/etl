"""Load a snapshot and create a meadow dataset."""

import xml.etree.ElementTree as ET
import zipfile

from owid.catalog import Table

from etl.helpers import PathFinder

# Get paths and naming conventions for current step.
paths = PathFinder(__file__)

# Base year of the OECD's constant-price series. The OECD rebases it at every release (2022, 2023, 2024...), and the API
# states it in the BASE_PER column of the constant-price rows. Garden's metadata declares the same year through
# `definitions.inflation_year`, so when this assertion fires, bump BOTH this constant and `inflation_year` in the garden
# .meta.yml, or every "constant YYYY US$" unit ships mislabelled.
CONSTANT_PRICE_BASE_YEAR = 2024

# Columns of each table of the API, with their new names. Measures, flow types and sectors keep the OECD's codes, which
# are the same as in the OECD's former bulk files; donors and recipients get their names.
# NOTE: Dimensions that the OECD fills with only one value in these tables (e.g. SECTOR and TYING_STATUS in DAC1) are
# checked and dropped.
DATASETS = {
    "dac1": {
        "columns": {
            "DONOR": "donor",
            "MEASURE": "aid_type",
            "FLOW_TYPE": "fund_flows",
            "UNIT_MEASURE": "unit_measure",
            "PRICE_BASE": "price_base",
            "TIME_PERIOD": "year",
            "OBS_VALUE": "value",
        },
        "fixed": {"SECTOR": "_Z", "TYING_STATUS": "_Z"},
    },
    "dac2a": {
        "columns": {
            "DONOR": "donor",
            "RECIPIENT": "recipient",
            "MEASURE": "aid_type",
            "UNIT_MEASURE": "unit_measure",
            "PRICE_BASE": "price_base",
            "TIME_PERIOD": "year",
            "OBS_VALUE": "value",
        },
        "fixed": {},
    },
    "dac5": {
        "columns": {
            "DONOR": "donor",
            "SECTOR": "sector",
            "MEASURE": "aid_type",
            "FLOW_TYPE": "fund_flows",
            "UNIT_MEASURE": "unit_measure",
            "PRICE_BASE": "price_base",
            "TIME_PERIOD": "year",
            "OBS_VALUE": "value",
        },
        "fixed": {"TYING_STATUS": "_Z"},
    },
}

# Codelist with the names of donors and recipients.
CODELIST_AREAS = "CL_AREA_ORG"

# SDMX namespaces.
NS_STRUCTURE = "{http://www.sdmx.org/resources/sdmxml/schemas/v2_1/structure}"
NS_COMMON = "{http://www.sdmx.org/resources/sdmxml/schemas/v2_1/common}"
NS_XML_LANG = "{http://www.w3.org/XML/1998/namespace}lang"


def run() -> None:
    #
    # Load inputs.
    #
    tables = []
    for dataset, config in DATASETS.items():
        # Retrieve snapshot.
        snap = paths.load_snapshot(f"official_development_assistance_{dataset}.zip")

        # Load data from snapshot, with the codes of all dimensions as text.
        tb = snap.read_in_archive("data.csv", dtype=str)
        # Names of codes are in the structure of the dataflow.
        with zipfile.ZipFile(snap.path) as zf:
            structure = ET.fromstring(zf.read("structure.xml"))

        #
        # Process data.
        #
        sanity_check_inputs(tb=tb, dataset=dataset, fixed=config["fixed"])

        # Keep the columns we use, with their new names.
        tb = tb[list(config["columns"])].rename(columns=config["columns"], errors="raise")
        tb["year"] = tb["year"].astype(int)
        tb["value"] = tb["value"].astype(float)

        # Replace the codes of donors and recipients with their names.
        names, parents = extract_area_names(structure=structure)
        donor_codes = set(tb["donor"])
        for column in ["donor", "recipient"]:
            if column in tb.columns:
                missing = set(tb[column]) - set(names)
                assert not missing, f"Codes of {column} without a name in the structure of {dataset}: {missing}"
                used = {code: names[code] for code in set(tb[column])}
                # A few codes share a name (e.g. "Micronesia", for the country and for the region): add their codes.
                shared = {name for name in used.values() if list(used.values()).count(name) > 1}
                used = {code: f"{name} ({code})" if name in shared else name for code, name in used.items()}
                tb[column] = tb[column].map(used)
                if column == "donor":
                    donor_names = used

        # Store the dimensions as categoricals, to keep the large tables small.
        index = [column for column in tb.columns if column != "value"]
        for column in index:
            if column != "year":
                tb[column] = tb[column].astype("category")

        # Improve table format.
        tables.append(tb.format(index, short_name=dataset))

        # Groups of each individual donor (e.g. a foundation is one of the private donors), from the codes' parents in the
        # code list. DAC2A has every donor.
        if dataset == "dac2a":
            rows = list_donor_groups(codes=donor_codes, names={**names, **donor_names}, parents=parents)
            tb_groups = snap.read_from_records(rows)
            tables.append(tb_groups.format(["donor", "group"], short_name="donor_groups"))

    #
    # Save outputs.
    #
    # Create a new meadow dataset with the same metadata as the snapshot.
    ds_meadow = paths.create_dataset(tables=tables, check_variables_metadata=True, default_metadata=snap.metadata)  # ty: ignore

    # Save changes in the new meadow dataset.
    ds_meadow.save()


def extract_area_names(structure: ET.Element) -> tuple[dict[str, str], dict[str, str]]:
    """Return the English name of every code of donors and recipients, and the parent of each code that has one."""
    names = {}
    parents = {}
    for codelist in structure.iter(NS_STRUCTURE + "Codelist"):
        if codelist.get("id") != CODELIST_AREAS:
            continue
        for code in codelist.findall(NS_STRUCTURE + "Code"):
            names[code.get("id")] = next(n.text for n in code.findall(NS_COMMON + "Name") if n.get(NS_XML_LANG) == "en")
            parent = code.find(NS_STRUCTURE + "Parent/Ref")
            if parent is not None:
                parents[code.get("id")] = parent.get("id")
    assert names, f"Codelist {CODELIST_AREAS} not found in the structure."
    return names, parents


def list_donor_groups(codes: set[str], names: dict[str, str], parents: dict[str, str]) -> list[dict]:
    """List each individual donor (a code that is no other donor's parent) with every group above it in the code list."""
    groups = {parents[code] for code in codes if code in parents}
    rows = []
    for code in sorted(codes - groups):
        parent = parents.get(code)
        while parent is not None:
            rows.append({"donor": names[code], "group": names[parent]})
            parent = parents.get(parent)
    assert rows, "No donor has a group in the code list."
    return rows


def sanity_check_inputs(tb: Table, dataset: str, fixed: dict[str, str]) -> None:
    """Check the dimensions we drop, the unit multiplier and the base year of constant prices."""
    for column, value in fixed.items():
        values = set(tb[column].unique())
        assert values == {value}, f"{column} in {dataset} has values {sorted(values)}; expected only {value!r}."

    # Amounts (and population) are in millions (unit multiplier 10^6), as in the OECD's former bulk files; percentages
    # (units "PT_...") have no multiplier.
    is_percentage = tb["UNIT_MEASURE"].str.startswith("PT_")
    assert set(tb.loc[~is_percentage, "UNIT_MULT"].unique()) == {"6"}, f"Unexpected unit multipliers in {dataset}."
    assert set(tb.loc[is_percentage, "UNIT_MULT"].unique()) <= {"0"}, f"Unexpected percentage multipliers in {dataset}."

    # The constant-price series must be in the base year we declare downstream.
    base_years = set(tb.loc[tb["PRICE_BASE"] == "Q", "BASE_PER"].unique())
    assert base_years == {str(CONSTANT_PRICE_BASE_YEAR)}, (
        f"Unexpected base year(s) of constant prices in {dataset}: {sorted(base_years)}. The OECD rebases its "
        "constant-price series at each release, so update CONSTANT_PRICE_BASE_YEAR here AND "
        "`definitions.inflation_year` in the garden .meta.yml."
    )

    # Each combination of dimensions must appear once.
    not_dimensions = ["DATAFLOW", "OBS_VALUE", "BASE_PER", "OBS_STATUS", "UNIT_MULT", "DECIMALS"]
    dimensions = [column for column in tb.columns if column not in not_dimensions]
    assert not tb.duplicated(subset=dimensions).any(), f"Duplicate rows in {dataset}."
