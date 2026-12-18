"""Utils

NOTE: Should not import from any other submodule in `etl.viz`, except `etl.viz.chart.exceptions`.
"""

import re
from collections import defaultdict
from copy import deepcopy
from itertools import product
from string import Formatter
from typing import Any

from deprecated import deprecated
from owid.catalog import Dataset, Table
from sqlalchemy.orm import Session

import etl.grapher.model as gm
from etl.config import (
    DEFAULT_GRAPHER_SCHEMA,
    DEFAULT_GRAPHER_SCHEMA_VERSION,
    GRAPHER_SCHEMA_URL_TEMPLATE,
    OWID_ENV,
    OWIDEnv,
)
from etl.db import read_sql
from etl.files import yaml_dump
from etl.paths import DATA_DIR
from etl.viz.chart.exceptions import ParamKeyError

CHART_DIMENSIONS = ["y", "x", "size", "color"]
INDICATORS_SLUG = "indicator"

# A choice of a dimension, as stored in the dimensional metadata of a column (e.g. "female", or 2021).
DimensionChoice = str | int

_GRAPHER_SCHEMA_VERSION_PATTERN = re.compile(r"^\d{3}$")
_GRAPHER_SCHEMA_URL_PATTERN = re.compile(r"^https://files\.ourworldindata\.org/schemas/grapher-schema\.\d{3}\.json$")


def resolve_grapher_schema(value: str | int | None) -> str:
    """Resolve an authored `grapher_schema` value into a full grapher schema URL.

    Two authoring forms are accepted:

    - short: `grapher_schema: "011"`
    - full:  `grapher_schema: https://files.ourworldindata.org/schemas/grapher-schema.011.json`

    `None` is rejected. There is deliberately no fallback: resolving an unpinned chart to
    whatever `DEFAULT_GRAPHER_SCHEMA` happens to be today would tell Grapher the config is already
    current, so a config authored against an older schema would skip migration — and the same
    config would resolve to a *different* version the next time the step runs. The pin has to be
    recorded in the config itself.
    """
    if value is None:
        raise ValueError(
            "No `grapher_schema` pinned. Add a top-level `grapher_schema` to the config YAML "
            f'recording the version its view configs were authored against — `grapher_schema: "'
            f'{DEFAULT_GRAPHER_SCHEMA_VERSION}"` for a config written today. Quote it: an '
            f"unquoted YAML value like `{DEFAULT_GRAPHER_SCHEMA_VERSION}` is parsed as octal."
        )

    if isinstance(value, str):
        if _GRAPHER_SCHEMA_URL_PATTERN.match(value):
            return value
        if _GRAPHER_SCHEMA_VERSION_PATTERN.match(value):
            return GRAPHER_SCHEMA_URL_TEMPLATE.format(version=value)

    # YAML 1.1 reads a bare `011` as an octal number, so it arrives here as 9 (or "9", once the
    # dataclass coerces it to a string). Point at the missing quotes, not at the mangled value.
    hint = ""
    if isinstance(value, int) or (isinstance(value, str) and re.match(r"^\d{1,2}$", value)):
        hint = (
            f" Quote it: an unquoted YAML value like `{DEFAULT_GRAPHER_SCHEMA_VERSION}` is parsed as"
            f' octal and silently becomes a different version, so write `grapher_schema: "'
            f'{DEFAULT_GRAPHER_SCHEMA_VERSION}"`.'
        )
    raise ValueError(
        f"Invalid `grapher_schema` value {value!r}. Expected a three-digit version as a quoted "
        f'string (e.g. "{DEFAULT_GRAPHER_SCHEMA_VERSION}") or a full schema URL (e.g. {DEFAULT_GRAPHER_SCHEMA}).{hint}'
    )


# combine
def records_to_dictionary(records, key: str):
    """Transform: [{key: ..., a: ..., b: ...}, ...] -> {key: {a: ..., b: ...}, ...}."""

    dix = {}
    for record in records:
        assert key in record, f"`{key}` not found in record: {record}!"
        dix[record[key]] = {k: v for k, v in record.items() if k != key}

    return dix


# common, model.core
def map_indicator_path_to_id(catalog_path: str, owid_env: OWIDEnv | None = None) -> str | int:
    # Check if given path is actually an ID
    if str(catalog_path).isdigit():
        return catalog_path

    # Get ID, assuming given path is a catalog path
    if owid_env is None:
        engine = OWID_ENV.engine
    else:
        engine = owid_env.engine
    with Session(engine) as session:
        db_indicator = gm.Variable.from_id_or_path(session, catalog_path)
        assert db_indicator.id is not None
        return db_indicator.id


def _is_grapher_step(step: str) -> bool:
    return re.match(r"^(data|data-private)://grapher/", step) is not None


def _table_names_in_db(dataset_uri: str) -> list[str]:
    """Names of the tables of a grapher dataset, read off the catalog paths of its indicators in the DB."""
    # `datasets.catalogPath` is the dataset URI without its `grapher/` channel.
    q = """
    select distinct substring_index(substring_index(v.catalogPath, '#', 1), '/', -1) as table_name
    from variables v
    join datasets d on d.id = v.datasetId
    where d.catalogPath = %(dataset_path)s and v.catalogPath is not null
    """
    df = read_sql(q, OWID_ENV.engine, params={"dataset_path": dataset_uri.removeprefix("grapher/")})
    return sorted(df["table_name"])


# .load_table_names_from_dependencies, .get_tables_by_name_mapping
def load_table_names_from_step(step: str) -> list[str]:
    """Names of the tables in the dataset of a dependency step.

    They come from the dataset on disk. When a grapher dataset isn't on disk, they come from the grapher DB
    instead: a chart only needs the names of the tables to resolve `table#indicator`, and its indicators have
    to be in the DB anyway. That lets a chart step run with `--only` against a staging server without building
    or downloading its upstream datasets.
    """
    uri = re.sub(r"^(data|data-private)://", "", step)
    if (DATA_DIR / uri / "index.json").exists():
        return Dataset(DATA_DIR / uri).table_names
    if not _is_grapher_step(step):
        raise FileNotFoundError(f"Dataset `{uri}` is not on disk. Build it first: `etlr {uri}`.")
    table_names = _table_names_in_db(uri)
    if not table_names:
        raise FileNotFoundError(
            f"Dataset `{uri}` is neither on disk nor in the grapher DB at `{OWID_ENV.conf.DB_HOST}`. "
            "If that is a staging server, push the branch and wait for its build to finish. "
            f"Otherwise build the dataset: `etlr {uri} --grapher`."
        )
    return table_names


# .has_duplicate_table_names
def load_table_names_from_dependencies(dependencies: set[str]) -> list[str]:
    table_names = []
    for step in dependencies:
        table_names.extend(load_table_names_from_step(step))
    return table_names


# core.create
def has_duplicate_table_names(dependencies: set[str]) -> bool:
    table_names = load_table_names_from_dependencies(dependencies)
    return len(table_names) != len(set(table_names))


# core.create
def get_tables_by_name_mapping(dependencies: set[str]) -> dict[str, list[str]]:
    """Dictionary mapping table short name to table object.

    Note that the format is {"table_name": [table_uri], ...}. This is because there could be collisions where multiple table names are mapped to the same table (e.g. two datasets could have a table with the same name).
    """
    tb_name_to_tb = defaultdict(list)

    for dep in dependencies:
        ## Ignore non-grapher dependencies
        if not _is_grapher_step(dep):
            continue

        # A dataset's URI is its path in the catalog, so it can be read off the step.
        dataset_uri = re.sub(r"^(data|data-private)://", "", dep)
        dataset_short_name = dataset_uri.split("/")[-1]
        for table_name in load_table_names_from_step(dep):
            table_uri = f"{dataset_uri}/{table_name}"
            # Add table -> uri
            tb_name_to_tb[table_name].append(table_uri)
            # Add dataset -> uri
            tb_name_to_tb[f"{dataset_short_name}/{table_name}"].append(table_uri)

    return tb_name_to_tb


# model.core
def validate_indicators_in_db(indicators, engine):
    """Check that indicators are in DB!"""
    q = """
    select
        id,
        catalogPath
    from variables
    where catalogPath in %(indicators)s
    """
    df = read_sql(q, engine, params={"indicators": tuple(indicators)})
    missing_indicators = set(indicators) - set(df["catalogPath"])
    if missing_indicators:
        raise ValueError(f"Missing indicators in DB: {missing_indicators}")


# .get_complete_dimensions_filter
def expand_combinations(dim_dict):
    # Normalize all values to lists (in case they are sets)
    keys = list(dim_dict)
    values = [list(dim_dict[k]) for k in keys]
    return [dict(zip(keys, combo)) for combo in product(*values)]


# model.core
def get_complete_dimensions_filter(
    dimensions_available: dict[str, set[str | None]], dimensions_filter: dict[str, Any]
) -> list[dict[str, str | None]]:
    """Given a dimension filter. A choice of `None` selects the views where the dimension doesn't apply."""
    dimensions_filter_complete = {}

    for dim, choices in dimensions_available.items():
        if dim not in dimensions_filter:
            dimensions_filter_complete[dim] = choices
        else:
            if dimensions_filter[dim] is None or isinstance(dimensions_filter[dim], str):
                assert dimensions_filter[dim] in choices, (
                    f"Choice {dimensions_filter[dim]} not found for dimension {dim}!"
                )
                dimensions_filter_complete[dim] = [dimensions_filter[dim]]
            elif isinstance(dimensions_filter[dim], list):
                assert all(choice in choices for choice in dimensions_filter[dim]), (
                    f"Choices {dimensions_filter[dim]} not found for dimension {dim}!"
                )
                dimensions_filter_complete[dim] = dimensions_filter[dim]

    return expand_combinations(dimensions_filter_complete)


# steps (public API, exported from etl.viz)
def filter_columns_by_dimension_choices(
    tb: Table,
    dimension_choices: dict[str, DimensionChoice | list[DimensionChoice]],
    drop_single_choice_dimensions: bool = True,
) -> Table:
    """Keep only the indicators of `tb` whose dimensions match `dimension_choices`.

    Use it when a chart should only use some choices of a dimension, e.g. one equivalence
    scale out of several, or two sexes out of three. Columns with no dimensional metadata at all
    (e.g. index columns like country or year) are always kept. The input table is not modified; a
    copy is returned.

    By default, any dimension that is left with a single choice after filtering is removed from the
    metadata of the kept columns and from the table-level metadata. That is usually what you want:
    a dimension with one choice renders as a dropdown with a single option. `Chart.save` prunes
    such dimensions too, but that happens too late for two reasons: `expand_config` would already
    have built one view per choice of the dimension you are filtering out, and `create_chart`
    fails earlier if the chart's YAML has hand-written views, since those views do not carry
    the dimension. Set `drop_single_choice_dimensions=False` to keep the dimensions as they are.

    Example: a table with indicators over `sex` (male, female) and `equivalence_scale` (square root,
    none)

        income__sex_male__scale_sqrt      dimensions: {"sex": "male", "equivalence_scale": "square root"}
        income__sex_female__scale_sqrt    dimensions: {"sex": "female", "equivalence_scale": "square root"}
        income__sex_male__scale_none      dimensions: {"sex": "male", "equivalence_scale": "none"}
        income__sex_female__scale_none    dimensions: {"sex": "female", "equivalence_scale": "none"}

    filtered with

        >>> tb = filter_columns_by_dimension_choices(tb, {"equivalence_scale": "square root"})

    becomes

        income__sex_male__scale_sqrt      dimensions: {"sex": "male"}
        income__sex_female__scale_sqrt    dimensions: {"sex": "female"}

    where `equivalence_scale` is gone from the column metadata and from `tb.m.dimensions`, while
    `sex` stays because it still has two choices.

    Parameters
    ----------
    tb : Table
        Table whose columns carry dimensional metadata, i.e. `tb[column].m.dimensions`.
    dimension_choices : dict[str, str | int | list[str | int]]
        Choices to keep, per dimension, e.g. `{"sex": "female"}`, `{"sex": ["female", "male"]}` or
        `{"sex": "female", "age": "adults"}`. Dimensions that are not listed are not filtered.
    drop_single_choice_dimensions : bool
        True to remove every dimension that is left with a single choice after filtering (not only
        the filtered ones), from the column metadata and from the table-level metadata.

    Raises
    ------
    ValueError
        If a dimension or a choice does not exist, if a column has dimensions but not one of the
        filtered ones, or if no single indicator carries all the requested choices at once.

    Notes
    -----
    Filtering down to one choice of every dimension leaves the surviving indicators with no
    dimensions at all. That is a legitimate way to filter a table down to a single indicator, but
    such a table cannot be expanded into a chart: `expand_config` skips indicators whose
    dimensions are empty and raises `MissingDimensionalIndicatorError`. Pass
    `drop_single_choice_dimensions=False` if you need the dimensions kept.

    """
    # Accept a single choice or a list of choices per dimension.
    choices_by_dimension = {
        dimension: list(choices) if isinstance(choices, list) else [choices]
        for dimension, choices in dimension_choices.items()
    }

    columns_keep = []
    columns_without_dimension = defaultdict(list)
    choices_found = defaultdict(set)
    # Dimensions carried by any indicator before filtering. Needed to tell a dimension that the
    # filtering emptied from an index dimension (e.g. country, year), which is listed in the
    # table-level metadata but never appears in an indicator's dimensions.
    dimensions_in_indicators = {dimension for column in tb.columns for dimension in (tb[column].m.dimensions or {})}
    for column in tb.columns:
        dims = tb[column].m.dimensions
        if not dims:
            # Columns with no dimensional metadata at all (e.g. country, year) are kept.
            columns_keep.append(column)
            continue
        keep = True
        for dimension, choices in choices_by_dimension.items():
            if dimension not in dims:
                columns_without_dimension[dimension].append(column)
                keep = False
                continue
            choices_found[dimension].add(dims[dimension])
            if dims[dimension] not in choices:
                keep = False
        if keep:
            columns_keep.append(column)

    for dimension, choices in choices_by_dimension.items():
        if not choices_found[dimension]:
            raise ValueError(f"Dimension '{dimension}' not found in any column of table '{tb.m.short_name}'.")
        # An indicator that has dimensions but not the one being filtered cannot be filtered, and keeping it
        # would add views for choices the caller excluded.
        if columns_without_dimension[dimension]:
            raise ValueError(
                f"Columns of table '{tb.m.short_name}' have dimensions, but not '{dimension}', so they cannot "
                f"be filtered by it: {sorted(columns_without_dimension[dimension])[:5]}. Drop them from the "
                f"table beforehand."
            )
        choices_missing = [choice for choice in choices if choice not in choices_found[dimension]]
        if choices_missing:
            raise ValueError(
                f"No column in table '{tb.m.short_name}' has dimension '{dimension}' with choice(s) "
                f"{sorted(str(choice) for choice in choices_missing)}. "
                f"Available choices: {sorted(str(choice) for choice in choices_found[dimension])}"
            )

    # Each choice exists on its own, but the requested combination may not occur on any single
    # indicator (e.g. only male/adult and female/child exist, and male/child was requested). Without
    # this check the result would silently contain no indicator at all, and a chart built from
    # it would fail later with a MissingDimensionalIndicatorError.
    if not any(tb[column].m.dimensions for column in columns_keep):
        raise ValueError(
            f"No column in table '{tb.m.short_name}' matches all of the requested dimension choices "
            f"{choices_by_dimension}. Each choice exists on its own, but no single indicator has that "
            f"combination of them."
        )

    # Copy so the metadata edits below don't modify the caller's table.
    tb = tb[columns_keep].copy()

    if drop_single_choice_dimensions:
        # Find the choices of each dimension that survived the filtering.
        choices_kept = defaultdict(set)
        for column in tb.columns:
            for dimension, choice in (tb[column].m.dimensions or {}).items():
                choices_kept[dimension].add(choice)
        dimensions_drop = {dimension for dimension, choices in choices_kept.items() if len(choices) == 1}

        # Drop them from the metadata of the kept indicators.
        for column in tb.columns:
            dims = tb[column].m.dimensions
            if dims:
                for dimension in dimensions_drop:
                    dims.pop(dimension, None)

        # A dimension carried only by columns that the filter removed keeps no choice at all, so it
        # is not in dimensions_drop, yet no indicator advertises it any more. Leaving it in the
        # table-level metadata trips expand_config's completeness check, so drop those too. Index
        # dimensions (country, year) are never indicator dimensions and must stay.
        dimensions_emptied = {dimension for dimension in dimensions_in_indicators if dimension not in choices_kept}

        # Drop them from the table-level metadata, if defined there.
        if tb.m.dimensions:
            tb.m.dimensions = [d for d in tb.m.dimensions if d["slug"] not in (dimensions_drop | dimensions_emptied)]

    return tb


# model.core
def unique_records(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Return a list of unique records based on a specific key."""
    # Deduplicate by converting to tuples (which are hashable)
    seen = set()
    unique_records = []
    for record in records:
        # Convert each dictionary to a frozenset of items (key-value pairs)
        items = frozenset(record.items())
        if items not in seen:
            seen.add(items)
            unique_records.append(record)
    return unique_records


###################################
# Potential functions to deprecate
###################################


# none
def dump_yaml_with_anchors(data):
    """
    Dump a dictionary to a YAML string, converting definition keys to anchors
    and replacing quoted alias strings with YAML aliases.

    Args:
        data (dict): The dictionary to dump.

    Returns:
        str: The YAML string with anchors and aliases.
    """
    # Dump the dict to a YAML string. Using default_flow_style=False to get block style.
    dumped = yaml_dump(data)

    # For any key in the definitions block starting with "def_",
    # insert an anchor. This regex finds lines with an indented key that starts with def_.
    dumped = re.sub(
        r"^(\s+)(def_[^:]+):(.*)$",
        lambda m: f"{m.group(1)}{m.group(2)}: &{m.group(2)}{m.group(3)}",
        dumped,
        flags=re.MULTILINE,
    )

    # Replace quoted alias strings like '*def_2329260084214905053'
    # with an unquoted alias *def_2329260084214905053.
    dumped = re.sub(r"""(['"])(\*def_[^'"]+)\1""", lambda m: m.group(2), dumped)

    return dumped


# .extract_definitions
def move_field_to_top(data, field):
    """
    Returns a new dictionary with the specified field moved to the top.
    If the field doesn't exist, returns the original dictionary.
    """
    if field not in data:
        return data

    # Create a new dictionary starting with the specified field
    new_data = {field: data[field]}

    # Add the remaining items in their original order
    for key, value in data.items():
        if key != field:
            new_data[key] = value

    return new_data


# none
def extract_definitions(config: dict) -> dict:
    config = deepcopy(config)

    definitions = defaultdict(dict)
    for view in config["views"]:
        # Create shared definitions
        for indicator in view["indicators"]["y"]:
            # Move some fields into definitions
            display = indicator["display"]
            for key in ("additionalInfo",):
                info = display[key]
                info = info.replace("\\n", "\n")

                h = "def_" + str(abs(hash(display[key])))

                definitions[key][h] = info
                display[key] = "*" + h

    if "definitions" not in config:
        config["definitions"] = {}
    config["definitions"].update(definitions)
    config = move_field_to_top(config, "definitions")

    return config


def _check_missing_fields(template: str, params: dict) -> None:
    """
    Scan a single format string and raise ParamKeyError
    if it references a key that is missing from params.
    """
    fmt = Formatter()
    missing = {
        field_name for literal_text, field_name, *_ in fmt.parse(template) if field_name and field_name not in params
    }
    if missing:
        raise ParamKeyError(f"Missing keys for placeholders {missing!r} in template: {template!r}")


def fill_placeholders(data, params) -> dict[str, Any] | list[Any] | set[Any] | tuple[Any] | str:
    """
    Recursively walk *data* (dicts, lists, tuples, sets, primitives) and
    replace any `{placeholder}` found in strings using values from *params*.

    Raises
    ------
    ParamKeyError
        If a placeholder key is referenced that is absent from *params*.
    """
    if isinstance(data, dict):
        return {k: fill_placeholders(v, params) for k, v in data.items()}

    if isinstance(data, (list, tuple, set)):
        container_type = type(data)
        return container_type(fill_placeholders(item, params) for item in data)

    if isinstance(data, str):
        _check_missing_fields(data, params)
        # All placeholders are present – safe to format
        return data.format(**params)

    # Any other type (int, bool, None, etc.) is returned unchanged
    return data


@deprecated("Use class method Chart.group_views instead.")
def group_views_legacy(views: list[dict[str, Any]], by: list[str]) -> list[dict[str, Any]]:
    """
    Group views by the specified dimensions. Concatenate indicators for the same group.

    :param views: List of views dictionaries.
    :param by: List of dimensions to group by.
    """
    views = deepcopy(views)

    grouped_views = {}
    for view in views:
        # Group key
        key = tuple(view["dimensions"][dim] for dim in by)

        if key not in grouped_views:
            if set(view["indicators"].keys()) != {"y"}:
                raise NotImplementedError(
                    "Only 'y' indicator is supported in groupby. Adapt the code for other fields."
                )

            if isinstance(view["indicators"]["y"], list):
                if len(view["indicators"]["y"]) > 1:
                    raise NotImplementedError(
                        "Only single indicator is supported in groupby. Adapt the code for multiple indicators."
                    )
                view["indicators"]["y"] = view["indicators"]["y"]
            else:
                view["indicators"]["y"] = [view["indicators"]["y"]]

            # Add to dictionary
            grouped_views[key] = view
        else:
            if isinstance(view["indicators"]["y"], list):
                if len(view["indicators"]["y"]) > 1:
                    raise NotImplementedError(
                        "Only single indicator is supported in groupby. Adapt the code for multiple indicators."
                    )
                indicator = view["indicators"]["y"][0]
            else:
                indicator = view["indicators"]["y"]
            grouped_views[key]["indicators"]["y"].append(indicator)

    return list(grouped_views.values())
