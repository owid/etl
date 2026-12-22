[![Build status](https://badge.buildkite.com/66cc67fc572120ca97b9ffff288d5d73cb33e019dd70323053.svg)](https://buildkite.com/our-world-in-data/owid-catalog-unit-tests)
[![PyPI version](https://badge.fury.io/py/owid-catalog.svg)](https://badge.fury.io/py/owid-catalog)
![](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13%20%7C%203.14-blue.svg)

# owid-catalog

_A Pythonic library for working with OWID data._

The `owid-catalog` library is the foundation of Our World in Data's data management system. It provides:

1. **Data APIs**: Access OWID's published data through unified client interfaces
2. **Data Structures**: Enhanced pandas DataFrames with rich metadata support

## Installation

```bash
pip install owid-catalog
```

## Quick Examples

### Accessing OWID Data

```python
from owid.catalog import fetch, search

# Search for charts (default)
charts = search("population")
tb = charts[0].fetch()

# Fetch data from OWID Chart at ourworldindata.org/grapher/life-expectancy
tb = fetch("life-expectancy")

# Search for tables
tables = search("population", kind="table", namespace="un")
tb = tables[0].fetch()

# Search indicators (using semantic search)
search("renewable energy", kind="indicator")
```

### Working with Data Structures

```python
from owid.catalog import Table
from owid.catalog import processing as pr

# Tables are pandas DataFrames with metadata
tb = Table(df, metadata={"short_name": "population"})

# Metadata propagates through operations
tb_filtered = tb[tb["year"] > 2000]  # Keeps metadata
tb_merged = pr.merge(tb1, tb2, on="country")  # Merges metadata
```

## Documentation

For detailed documentation, see:
- **[API Reference](https://docs.owid.io/projects/etl/libraries/catalog/api/)**: ChartsAPI, IndicatorsAPI, TablesAPI
- **[Data Structures](https://docs.owid.io/projects/etl/libraries/catalog/structures/)**: Dataset, Table, Variable, metadata handling
- **[Full Documentation](https://docs.owid.io/projects/etl/libraries/catalog/intro/)**: Complete library documentation
- **[Agent skill](https://github.com/owid/etl/blob/master/lib/catalog/skills/owid-catalog/SKILL.md)**: guide for AI agents using the library for data analysis

## Architecture

```mermaid
graph TB
etl -->|reads| snapshot[upstream datasets]
etl -->|generates| s3[data catalog]
catalog[owid-catalog] -->|queries| s3
```

This library is part of OWID's [ETL project](https://github.com/owid/etl), which contains recipes for all datasets we publish.

## Development

You need Python 3.11+, `uv` and `make` installed. Clone the repo, then you can simply run:

```
# run all unit tests and CI checks
make test

# watch for changes, then run all checks
make watch
```

Maintainer notes — how the version is bumped, how a release reaches PyPI, and which checks actually cover this directory — are in [`DEVELOPMENT.md`](DEVELOPMENT.md).

## Changelog

### `v1.7.2`
- **Fix:** `s3_utils.download_s3_folder` raises an `UploadError` that names the files it could not download. It used to return as if the folder was complete, with a file missing or an older copy in its place

### `v1.7.1`
- **Fix:** `tb.groupby(...)[["a", "b"]].apply(func)` passes `func` only the selected columns again, as pandas does. Since `v1.2.8` it received every column of the table, so a function that looks at all the columns it gets (counting missing values, for example) returned wrong results without an error

### `v1.7.0`
- **Removed `VariableMeta.licenses` and `DatasetMeta.licenses`** (and the `Indicator.licenses` and `Dataset.licenses` properties), along with `get_unique_licenses_from_indicators` and `get_unique_licenses_from_tables`. A license belongs to the origin it comes from: use `Origin.license`, or `VariableMeta.license` for the license of the indicator itself. Metadata files that still have a `licenses` key load without error, and the key is ignored

### `v1.6.0`
- **Removed** the `schema_org` module (`dataset_to_schema_org`, `TableSchemaInput` and its helpers): OWID no longer publishes Schema.org JSON-LD for catalog datasets, and nothing replaces it

### `v1.5.2`
- Dev tooling: ty 1.1.0; type-ignore comments use the rule names ty 1.0 introduced. No change in behavior

### `v1.5.1`
- Docstrings and error messages use the poverty explorer as their example explorer URL, since the CO₂ explorer they used is being retired. No change in behavior

### `v1.5.0`
- `Client.charts.search`, `Client.indicators.search` and `Client.tables.search` rank results by popularity again. The scores now come from `https://files.ourworldindata.org/analytics_popularity.parquet`, downloaded once per process (~0.4 MB). The public Datasette they were read from has been retired, so in earlier versions every result has `popularity` 0.0
- If the file can't be downloaded, a search warns and returns its results unranked, where it used to fail silently
- **Removed `owid.catalog.api.datasette`** (`DatasetteAPI`, `DatasetteTable`), the client for that Datasette. To query the same tables with SQL, attach `https://files.ourworldindata.org/public.duckdb` with DuckDB

### `v1.4.3`
- **Indicator annotations:** new `VariableMeta.annotations`, a list of `Annotation(text, entities, time, time_end, dimensions)` set from `annotations` in `.meta.yml`. Each annotation is a short note shown on charts, optionally tied to some entities and to a point or range in time
  - `time` and `time_end` are years for yearly data, and `YYYY-MM-DD` dates for daily, weekly, monthly or quarterly data. YAML dates and years given as strings are normalized to these forms
  - `time_end` also accepts `latest`, for a range that runs to the end of the data. ETL replaces it with the last time of each entity's data when it upserts the indicator
  - A string in `entities`, a malformed time, a `time_end` without `time`, a mix of a year and a date, or a range that ends before it starts raises where the annotation is set
  - `dimensions` scopes an annotation to some values of the extra index levels of a long table
- Combining indicators keeps the annotations of all of them, without duplicates
- `update_variable_metadata` drops annotations whose text renders empty through Jinja

### `v1.4.2`
- No change to the API. The explorer examples in the docstrings of `Client.charts.fetch` and `quick.get` use the CO2 explorer: the COVID-19 explorer is moving to `/grapher/covid`, and the energy explorer is no longer published

### `v1.4.1`
- The sources table (`Table.sources`, and the `sources.csv` of a dataset page) has a `title_snapshot` column, which tells apart several files of one data product: those share a `label`, the one the codebook uses

### `v1.4.0`
- **`DatasetMeta.jsonld` is renamed `DatasetMeta.dataset_page`** (`dataset: dataset_page: true` in a step's `.meta.yml`). The flag opts a dataset into a whole public page (data files, codebook, sources, README, manifest), of which the Schema.org JSON-LD is one file. An `index.json` that still has `jsonld` loads without error, with `dataset_page` false until the dataset is rebuilt

### `v1.3.1`
- No change to the package. Dev tooling: the lockfile now resolves only for Python >= 3.11.5, so it no longer pins a vulnerable soupsieve 2.x for Python 3.11.0–3.11.4

### `v1.3.0`
- **`Dataset.read()` returns strings as pandas' default `str` dtype** (pyarrow-backed, `NaN` for missing values) instead of `string[pyarrow]` (`pd.NA` for missing values), through `owid-repack>=0.2.0`. Strings read from a dataset now behave like strings pandas 3 creates: merging on them no longer turns the key into `object`, and comparisons give `False` rather than `<NA>` for missing values. Check for missing values with `pd.isna()`, not `is pd.NA`. `ds[...]` and `read(safe_types=False)` are unchanged
- `description_key` items that YAML parses as mappings (a plain item containing `: `) raise a `ValueError` that names the indicator and says to quote the item, instead of a bare assertion
- Tests that call live services (the catalog, ourworldindata.org, files.ourworldindata.org) are marked `integration`: `make unittest` skips them and `make test-integration` runs them

### `v1.2.9`
- `ResponseSet(_ui_advanced=True)` keeps the flag: Pydantic dropped constructor arguments for private attributes, so search results never got the advanced display
- Dev tooling: ruff 0.16.10, ty 0.0.85

### `v1.2.8`
- **pandas 3 support:** `pandas>=2.2.3,<4` (was `<3`), and requires `owid-datautils>=0.6.12` and `owid-repack>=0.1.12`, which allow pandas 3 too
- **Behavior kept from pandas 2 on pandas 3**
  - `Indicator.replace` and `Table.replace` on a categorical replace its categories, as pandas 2 did: a new value renames the category, an existing one merges into it, and NaN removes it. pandas 3 raises on a value that isn't already a category
  - `Table.groupby().apply()` passes the grouping columns to the function, since pandas 3 removed `include_groups=True`
  - `Table.set_index(verify_integrity=True)` checks uniqueness itself, since pandas 3 deprecates the argument; `Table.format` relies on it
  - `Indicator.fillna()` without a value raises, as in pandas 2; pandas 3 silently fills nothing
- **Fixes for the pandas `str` dtype:** search results map missing `title`/`description` to `None`, display truncation also covers `str` columns, and `read_csv` with categorical dtypes parses in one pass

### `v1.2.7`
- Dependency security updates (tornado 6.5.9, urllib3 2.8.0)

### `v1.2.6`
- **Documentation rendered from metadata** (new `core.docs` module)
  - `Dataset.readme()` renders a Markdown README for a dataset: its description, one block per table (citation, indicators, sources), its changelog, the processing note, license and download links
  - New `Table.sources` table of the distinct origins behind a table's columns; `Table.codebook` is rebuilt on the same helpers, and its `source` column uses the same labels
- **Dataset changelog:** new `DatasetMeta.changelog`, a list of `ChangelogEntry(date, changes)`, set from `dataset.changelog` in `.meta.yml`. Dates are stored as `YYYY-MM-DD` strings, and a malformed entry raises where it is set. The README renders it as its own "Changelog" section, and it never enters the description
- **Schema.org JSON-LD**
  - Descriptions over Google Dataset Search's 5,000-character limit raise instead of producing a record Google rejects
  - Each table's nested Dataset repeats the `creator`, since Google validates nested Datasets on their own
  - `dataset_keywords()` is public (was `_keywords`)
- Docstrings say "data producer" instead of "data provider"

### `v1.2.5`
- Remove the leftover `multidim` channel from `CHANNEL` in `core.datasets` and `core.paths`. MDIM configs were written as datasets under `data/multidim/` for a short while in 2025; they have lived outside the data catalog since, so the channel only made the publish job look for an empty folder and write an empty index file on every deploy
- Render metadata Jinja in a `SandboxedEnvironment`, so a producer-supplied value containing `<<` or `<%` cannot walk `__class__`/`__subclasses__` on whatever runs the ETL
- Fail loudly on a character-exploded `description_key` (a markdown string that was iterated character by character): `Markdown` is now a `str` subclass that raises `TypeError` on iteration, alongside a new `validate_description_key_list()` sanity check
- New `s3_utils.object_exists()` to check for an object without downloading it

### `v1.2.4`
- **Python support**
  - Add Python 3.14, drop Python 3.10 (`requires-python = ">=3.11, <3.15"`)
  - Drop the `typing_extensions` fallbacks for `Self`, `Required` and `NotRequired`
- **`description_key` becomes free-form markdown**
  - `VariableMeta.description_key` is now a markdown string
  - A list of bullet points is still accepted (items may carry per-item Jinja) and is converted to a markdown list after rendering — the grapher only ever sees a string
  - New `description_key_to_string()` in `owid.catalog.core.meta`, reproducing how the grapher rendered those lists before
- **Display metadata**
  - Add `display.timeInterval` (`day`, `week`, `month`, `quarter`, `year`, `decade`)
  - Remove the deprecated `display.yearIsDay`

### `v1.2.3`
- `combine_indicators_processing_level` tolerates unrendered Jinja templates in `processing_level` instead of asserting on an unknown level — when a template is combined with a literal it overstates rather than understates the result, since `processing_level` feeds licensing downstream
- `s3_utils.upload()` accepts `content_type` and `cache_control`
- Catalog JSON-LD (`schema_org`): license and keyword fixes, `citation` dropped
- Dependency bumps for security advisories

### `v1.2.2`
- Add `owners` to `DatasetMeta`
- New `Dataset.update_metadata_from_dict()` and `yaml_metadata.update_metadata_from_dict()`, for callers that already hold parsed metadata rather than a YAML path (used by the Owl runner)
- New `schema_org` module emitting schema.org JSON-LD for catalog datasets and tables, with follow-ups: stable short landing-page URLs, table descriptions filled from existing metadata, an explicit dataset description requirement, and unrendered Jinja templates kept out of the output
- YAML variable checks accept a long-format base name as a match for pivoted `{base}__{dim}_{value}` columns, so a `long_to_wide` override block is no longer flagged as a typo
- Republished to PyPI after the `ty` upgrade, with no functional change of its own

### `v1.2.1`
- Send `User-Agent: owid-catalog/<version> (python <x.y.z>)` on every outbound HTTP call, via a shared `requests.Session` in `owid.catalog.api.utils` (plus `STORAGE_OPTIONS` for the pandas reads that cannot take a session)
- `prune_dict()` keeps explicitly-empty values for keys listed in `KEEP_IF_EMPTY`: `chartTypes: []` is a meaningful "render no chart-type toggles" override, not the same as an absent key

### `v1.2.0`
- **Remove legacy `Source` metadata (origins only)**
  - Removed `Source` class from `owid.catalog.core.meta`
  - Removed `sources` field from `VariableMeta` and `DatasetMeta` (use `origins` instead)
  - Removed `if_source_exists` parameter from `Dataset.update_metadata` (use `if_origins_exist`)
  - Removed `get_unique_sources_from_indicators` helper
  - Removed `sources` aggregation from `combine_indicators_metadata`

### `v1.1.0`
- **Remove processing log feature**
  - Removed `ProcessingLog` and `processing_log` module from `owid.catalog.core`
  - Removed `combine_indicators_processing_logs` helper
  - Removed `update_log` / `amend_log` methods on `Indicator`
  - Removed processing-log tracking from `Table` arithmetic operations (`__add__`, `__sub__`, `__mul__`, etc.)
  - Removed `processing_log` field from `VariableMeta`

### `v1.0.1`
- **ResponseSet ergonomics**
  - Remove deprecated `ResponseSet.results` property (use `.items` instead)
  - Add `.to_dict()` method for serializing results to plain dicts (useful for AI/LLM context windows)
  - Add `all_fields` parameter to `.to_frame()` to temporarily override display mode without mutating instance state

### `v1.0.0`
- **New unified Client API**
  - `owid.catalog.Client` as single entry point with `ChartsAPI`, `IndicatorsAPI`, `TablesAPI`
  - Quick access via `search()` and `fetch()` convenience functions
  - Rich result types: `ChartResult`, `IndicatorResult`, `TableResult` with `ResponseSet` container
- **Charts API**
  - Fetch chart data by slug, URL, or slug with query params
  - Parse chart slugs from grapher/explorer URLs via `parse_chart_slug()`
  - Explorer best-effort fetching with graceful error handling
  - `set_ui_advanced()` / `set_ui_basic()` for display configuration
- **Tables API**
  - Search catalog by table, namespace, version, dataset, and channel
  - Fetch tables directly by catalog path
  - Embedded catalog index with local caching
- **Indicators API**
  - Semantic search via `search.owid.io` vector embeddings
  - Sort by relevance (similarity + popularity blend) or similarity only
  - `fetch()` for single-column indicator or `fetch_table()` for the full table
- **Search & discovery**
  - Fuzzy, exact, contains, and regex matching modes
  - `.latest()` filtering to keep only newest versions
  - Popularity scores (0.0-1.0) from analytics views, results sorted by popularity
  - `refresh_index` parameter to force catalog index reload
- **Data structures integration**
  - All `fetch()` methods return `owid.catalog.Table` with full metadata
  - `CatalogPath` helper for parsing catalog paths
  - Lazy loading with `load_data=False` for deferred data access
- **Library reorganization**
  - Restructured into `owid.catalog.core` (data structures) and `owid.catalog.api` (remote access)
  - `catalog.find()` deprecated in favor of `Client().tables.search()` (backwards compat maintained)
  - Legacy code moved to `owid.catalog.api.legacy`
  - New dependencies: `pydantic` v2.0+
- **Private data support**
  - Private datasets served from separate R2 bucket
  - API can fetch private data from private bucket
- **Performance**
  - Vectorized operations replacing `iterrows()` in TablesAPI
  - Embedded catalog index loading (removed ETLCatalog dependency)
  - Modularized search into helper methods
- **Other**
  - Thumbnail display in `ResponseSet` for chart results
  - JSON output format support
  - Comprehensive exception handling: `ChartNotFoundError`, `LicenseError`
  - API URLs immutable with Pydantic `Field(frozen=True)`

<details>
<summary>See previous versions</summary>

#### `v0.4.5`
- Allow both `table` and `dataset` parameters in `find()` (they can now be used together)
- Migrate from pyright to ty type checker for improved type checking

#### `v0.4.4`
- Enhanced `find()` with better search capabilities:
  - Case-insensitive search by default (use `case=True` for case-sensitive)
  - Regex support enabled by default for `table` and `dataset` parameters
  - New fuzzy search with `fuzzy=True` - typo-tolerant matching sorted by relevance
  - Configurable fuzzy threshold (0-100) to control match strictness
- New dependency: `rapidfuzz` for fuzzy string matching

#### `v0.4.3`
- Fixed minor bugs

#### `v0.4.0`
- **Highlights**
  - Support for Python 3.10-3.13 (was 3.11-3.13)
  - Drop support for Python 3.9 (breaking change)
- **Others**
  - Deprecate Walden.
  - Dependencies: Change `rdata` for `pyreadr`.
  - Support: indicator dimensions.
  - Support: MDIMs.
  - Switched from Poetry to UV package manager.
  - New decorator `@keep_metadata` to propagate metadata in pandas functions.
- Fixes: `Table.apply`, `groupby.apply`, metadata propagation, type hinting, etc.

#### `v0.3.11`
- Add support for Python 3.12 in `pypackage.toml`

#### `v0.3.10`
- Add experimental chart data API in `owid.catalog.charts`

#### `v0.3.9`
- Switch from isort & black & fake8 to ruff

#### `v0.3.8`
- Pin dataclasses-json==0.5.8 to fix error with python3.9

#### `v0.3.7`
- Fix bugs.
- Improve metadata propagation.
- Improve metadata YAML file handling, to have common definitions.
- Remove `DatasetMeta.origins`.

#### `v0.3.6`
- Fixed tons of bugs
- `processing.py` module with pandas-like functions that propagate metadata
- Support for Dynamic YAML files
- Support for R2 alongside S3

#### `v0.3.5`
- Remove `catalog.frames`; use `owid-repack` package instead
- Relax dependency constraints
- Add optional `channel` argument to `DatasetMeta`
- Stop supporting metadata in Parquet format, load JSON sidecar instead
- Fix errors when creating new Table columns

#### `v0.3.4`
- Bump `pyarrow` dependency to enable Python 3.11 support

#### `v0.3.3`
- Add more arguments to `Table.__init__` that are often used in ETL
- Add `Dataset.update_metadata` function for updating metadata from YAML file
- Python 3.11 support via update of `pyarrow` dependency

#### `v0.3.2`
- Fix a bug in `Catalog.__getitem__()`
- Replace `mypy` type checker by `pyright`

#### `v0.3.1`
- Sort imports with `isort`
- Change black line length to 120
- Add `grapher` channel
- Support path-based indexing into catalogs

#### `v0.3.0`
  - Update `OWID_CATALOG_VERSION` to 3
  - Support multiple formats per table
  - Support reading and writing `parquet` files with embedded metadata
  - Optional `repack` argument when adding tables to dataset
  - Underscore `|`
  - Get `version` field from `DatasetMeta` init
  - Resolve collisions of `underscore_table` function
  - Convert `version` to `str` and load json `dimensions`

#### `v0.2.9`
- Allow multiple channels in `catalog.find` function

#### `v0.2.8`
- Update `OWID_CATALOG_VERSION` to 2

#### `v0.2.7`
- Split datasets into channels (`garden`, `meadow`, `open_numbers`, ...) and make garden default one
- Add `.find_latest` method to Catalog

#### `v0.2.6`
- Add flag `is_public` for public/private datasets
- Enforce snake_case for table, dataset and variable short names
- Add fields `published_by` and `published_at` to Source
    - Added a list of supported and unsupported operations on columns
    - Updated `pyarrow`

#### `v0.2.5`
- Fix ability to load remote CSV tables

#### `v0.2.4`
- Update the default catalog URL to use a CDN

#### `v0.2.3`
- Fix methods for finding and loading data from a `LocalCatalog`

#### `v0.2.2`
- Repack frames to compact dtypes on `Table.to_feather()`

#### `v0.2.1`
- Fix key typo used in version check

#### `v0.2.0`
- Copy dataset metadata into tables, to make tables more traceable
- Add API versioning, and a requirement to update if your version of this library is too old

#### `v0.1.1`
- Add support for Python 3.8

#### `v0.1.0`

- Initial release, including searching and fetching data from a remote catalog

</details>
