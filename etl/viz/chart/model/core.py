"""Model for charts."""

import inspect
import json
import re
import uuid
from collections import defaultdict
from collections.abc import Callable
from copy import deepcopy
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, TypedDict

import fastjsonschema
import pandas as pd
import yaml
from owid.catalog.core.meta import GrapherConfig, description_key_to_string, validate_description_key_list
from owid.catalog.core.utils import underscore
from structlog import get_logger
from typing_extensions import Self

import etl.config as etl_config
from apps.chart_sync.admin_api import AdminAPI
from etl.config import DEFAULT_GRAPHER_SCHEMA_VERSION, OWID_ENV, OWIDEnv
from etl.files import yaml_dump
from etl.paths import SCHEMAS_DIR, VIZ_DIR
from etl.viz.chart.exceptions import DuplicateChartViews, DuplicateValuesError
from etl.viz.chart.model.base import MDIMBase, pruned_json
from etl.viz.chart.model.dimension import Dimension, DimensionChoice
from etl.viz.chart.model.params import GroupViewsConfig
from etl.viz.chart.model.view import CommonView, View, ViewIndicators
from etl.viz.chart.utils import (
    fill_placeholders,
    get_complete_dimensions_filter,
    get_tables_by_name_mapping,
    map_indicator_path_to_id,
    resolve_grapher_schema,
    unique_records,
    validate_indicators_in_db,
)

# Logging
log = get_logger()

# Query params that Grapher reads from a chart URL. Dimension slugs are also encoded as query
# params on multidim/explorer pages, so they must not collide with these.
# Source: `GRAPHER_QUERY_PARAM_KEYS` in owid-grapher (packages/@ourworldindata/types/src/
# grapherTypes/GrapherTypes.ts), plus `hideControls` (a page-level param not in that list).
GRAPHER_RESERVED_QUERY_PARAMS = {
    "country",
    "endpointsOnly",
    "facet",
    "focus",
    "globe",
    "globeRotation",
    "globeZoom",
    "hideControls",
    "mapSelect",
    "overlay",
    "peerCountries",
    "region",
    "showNoDataArea",
    "showSelectionOnlyInTable",
    "stackMode",
    "tab",
    "tableFilter",
    "tableSearch",
    "time",
    "uniformYAxis",
    "xScale",
    "yScale",
    "year",
    "zoomToSelection",
}


class _GroupedViewsEntry(TypedDict):
    overwrite: bool
    views: list[View]
    dimension: str
    choice_new: str
    choices: list[str]
    replace: bool


@pruned_json
@dataclass
class Definitions(MDIMBase):
    common_views: list[CommonView] | None = None

    def __post_init__(self):
        # Validate that there is no duplicate common view (based on dimensions)
        if self.common_views is not None:
            if not (
                isinstance(self.common_views, list) and all(isinstance(view, CommonView) for view in self.common_views)
            ):
                raise TypeError("`common_views` must be a list!")

            records = []
            for view in self.common_views:
                records.append(view.dimensions)

            df = pd.DataFrame.from_records([r if r else {} for r in records])

            if df.duplicated().any():
                info = df[df.duplicated()].to_dict(orient="records")
                raise ValueError(f"Duplicate common views found! {info}")


# Page types a multidim can be shown as (grapher's `MultiDimExplorerPresentation.pageType`).
CHART_PAGE_TYPES = ("data-explorer",)


@pruned_json
@dataclass
class ChartPresentation(MDIMBase):
    """The kind of page a multidim is shown as. Without it, the multidim is a plain data page.

    Uploaded camelCased (`pageType`, `explorerSubtitle`), as grapher expects.
    """

    page_type: str
    # Shown on the multidim's card on the explorers page.
    explorer_subtitle: str

    def __post_init__(self):
        if self.page_type not in CHART_PAGE_TYPES:
            raise ValueError(f"Invalid `presentation.page_type`: {self.page_type}. Accepted values: {CHART_PAGE_TYPES}")
        if not self.explorer_subtitle:
            raise ValueError("`presentation.explorer_subtitle` must not be empty.")


@pruned_json
@dataclass
class Chart(MDIMBase):
    """Config of a chart or multidim; `Explorer` subclasses it for explorers."""

    dimensions: list[Dimension]
    views: list[View]
    catalog_path: str

    _definitions: Definitions

    # Optional for single charts (`dimensions: []`) and map-only mdims.
    # See `validate_required_fields()` for the per-chart-type rules.
    title: dict[str, str] | None = None
    default_selection: list[str] | None = None

    # The chart's stable identity (`charts.configId` in grapher). Required for — and only
    # valid on — single charts (`dimensions: []`); mdims are identified by
    # their catalog path instead. See `validate_chart_config_id()`.
    chart_config_id: str | None = None

    # Public URL slug. Required for single charts; optional for mdims. Applied only when grapher
    # creates the chart or the mdim has no slug yet; an existing slug is never changed from ETL.
    slug: str | None = None

    dependencies: set[str] = field(default_factory=set)
    topic_tags: list[str] | None = None
    # Only valid on mdims. See `validate_presentation()`.
    presentation: ChartPresentation | None = None
    # Grapher chart-config schema version that this chart's view configs were authored
    # against. Short ("011") or full URL form; see `resolve_grapher_schema`. Grapher uses it as the
    # `$schema` of every view config, and skips config migrations entirely when it is missing.
    # Required for mdims and single charts (`required` in multidim-schema.json, re-checked by
    # `validate_grapher_schema_pinned()` on save); `None` only for explorers, which reject it.
    grapher_schema: str | None = None
    _default_dimensions: dict[str, str | None] | None = None

    # The published "download the complete dataset" package covering every
    # dimension combination, as opposed to the per-view download. Shape matches
    # grapher's DownloadPackage type. Not authored by hand: `save()` builds the
    # package and fills this in, so a chart whose save() was passed
    # `download_package=False` (or that failed to build one) leaves it None and
    # its page renders exactly as before.
    download_package: dict | None = None

    # Internal use. For save() method.
    _chart_type: str | None = field(init=False, default="multidim")
    _group_operations_done: int = field(init=False, default=0)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> Self:
        """Coerce the dictionary into the expected shape before passing it to the parent class."""
        # Make a shallow copy so we don't mutate the user's dictionary in-place
        data = dict(d)

        # If dictionary contains field 'definitions', change it for '_definitions'
        if "definitions" in data:
            data["_definitions"] = data["definitions"]
            del data["definitions"]
        else:
            data["_definitions"] = Definitions()

        # If dictionary contains field 'definitions', change it for '_definitions'
        if "default_dimensions" in data:
            data["_default_dimensions"] = data["default_dimensions"]
            del data["default_dimensions"]

        # A single chart's only view has no dimensions, and saving drops empty values: restore
        # them, so a saved single chart can be read back (e.g. by a multidim built from it).
        if "views" in data:
            data["views"] = [
                {"dimensions": {}, **view} if isinstance(view, dict) and "dimensions" not in view else view
                for view in data["views"]
            ]

        # Now that data is in the expected shape, let the parent class handle the rest
        return super().from_dict(data)

    def __post_init__(self):
        # Sanity check
        assert "#" in self.catalog_path, "Catalog path should be in the format `path#name`."

        if isinstance(self.dependencies, list):
            # Convert list to set
            self.dependencies = set(self.dependencies)

        # Fail at authoring time on a malformed pin, rather than at upsert time. A *missing* pin is
        # caught by schema validation and by `validate_grapher_schema_pinned()`, not here: this runs
        # for every Chart ever constructed, including ones assembled field-by-field.
        if self.grapher_schema is not None:
            resolve_grapher_schema(self.grapher_schema)

    @property
    def definitions(self) -> Definitions:
        return self._definitions

    @property
    def default_dimensions(self) -> dict[str, str | None] | None:
        return self._default_dimensions

    @default_dimensions.setter
    def default_dimensions(self, view_dimensions: dict[str, str | None]) -> None:
        """Set the default view for the chart.

        Args:
            view_dimensions: Dictionary mapping dimension slugs to their choice values
                representing the view that should be displayed by default.

        Raises:
            ValueError: If the view dimensions don't correspond to any existing view
        """
        # Validate that this view actually exists
        if not isinstance(view_dimensions, dict):
            raise ValueError(f"Cannot set default view to {view_dimensions}: must be of type `dict`")

        found = False
        for view in self.views:
            if all(view.dimensions.get(dim) == choice for dim, choice in view_dimensions.items()):
                found = True
                break

        if not found:
            raise ValueError(f"Cannot set default view to {view_dimensions}: no view matches these dimensions")

        self._default_dimensions = view_dimensions

    @property
    def v(self):
        return self.views

    @property
    def d(self):
        return self.dimensions

    @property
    def local_config_path(self) -> Path:
        # energy/latest/energy_prices#energy_prices -> viz/chart/energy/latest/energy_prices/energy_prices.config.json
        if self._chart_type is None:
            raise ValueError("_chart_type must have a value!")
        # Charts are `viz://chart` steps, explorers `viz://explorer` steps.
        channel = "explorer" if self._chart_type == "explorer" else "chart"
        return VIZ_DIR / channel / (self.catalog_path.replace("#", "/") + ".config.json")

    @property
    def local_download_package_dir(self) -> Path:
        # Where the download package's files are written before being uploaded to R2.
        # Kept next to the local config JSON, for the same reason: so the artifacts a
        # run published can be inspected on disk afterwards.
        return self.local_config_path.parent / "download_package"

    @property
    def short_name(self):
        _, name = self.catalog_path.split("#")
        return name

    @property
    def schema_path(self) -> Path:
        return SCHEMAS_DIR / f"{self._chart_type}-schema.json"

    def save_config_local(self) -> None:
        log.info(f"Exporting chart config to {self.local_config_path}")
        self.save_file(self.local_config_path, force_create=True)

    def save(  # ty: ignore[incompatible-method-override]
        self,
        owid_env: OWIDEnv | None = None,
        tolerate_extra_indicators: bool = False,
        prune_choices: bool = True,
        prune_dimensions: bool = True,
        download_package: bool = True,
    ):
        # Ensure we have an environment set
        if owid_env is None:
            owid_env = OWID_ENV

        # Resolve short-form catalog paths ("table#column") to full paths using the DAG.
        # process_views already did this at create-time; we redo it here to pick up
        # indicators or map.columnSlug values set afterwards.
        tables_by_name = get_tables_by_name_mapping(self.dependencies)
        for view in self.views:
            view.expand_paths(tables_by_name)

        # Prune non-used dimension choices
        if prune_choices:
            self.prune_dimension_choices()

        # Ensure that all views are in choices
        self.validate_views_with_dimensions()

        # Validate duplicate views
        self.check_duplicate_views()

        # Check that no choice name or slug is repeated
        self.validate_choice_uniqueness()

        # Check that no choice name or slug is repeated
        self.validate_dimension_uniqueness()

        # Check that no dimension slug collides with a query param reserved by Grapher
        self.validate_dimension_slugs_not_grapher_query_params()

        # Validate that datasets used are part of the dependencies
        indicators = self.indicators_in_use(tolerate_extra_indicators)
        self.validate_indicators_are_from_dependencies(indicators)

        # Check that all indicators in chart exist (needs the DB, so only when we may write to it)
        if etl_config.GRAPHER_ENABLED:
            validate_indicators_in_db(indicators, owid_env.engine)

        # Ensure at least one topic tag is set (needed for search)
        # Disabled as it is not really necessary? This fails on CI/CD for explorers
        # self.validate_topic_tags()

        # Top-level title / default_selection are required only for mdims (and only conditionally
        # for default_selection). Single-chart charts (`dimensions: []`) ignore both.
        self.validate_title()
        self.validate_default_selection()

        # Single charts must declare their grapher identity (`chart_config_id`); mdims must not.
        self.validate_chart_config_id()

        # Single charts must declare their slug.
        self.validate_slug()

        # Only mdims can set a page presentation.
        self.validate_presentation()

        # Run sanity checks on grouped views
        self.validate_grouped_views()

        # Check that no view carries a corrupted description_key
        self.validate_description_keys()

        # Require a schema pin (mdims and single charts; explorers have no equivalent)
        self.validate_grapher_schema_pinned()

        # Warn about view configs that shadow the chart-level schema pin
        self.warn_on_view_schema_overrides()

        # Sort views based on dimension order
        self.sort_views_based_on_dimensions()

        # Pick default view first
        self.sort_views_with_default_first()

        # TODO: Prune dimensions if only one choice is in use
        if prune_dimensions:
            self.prune_dimensions()

        # Snake case all slugs (in dimensions and views)
        self.snake_case_slugs()

        # Export config to local directory in addition to uploading it to MySQL for debugging.
        self.save_config_local()

        # Without the write permission (`etlr` without --grapher), the local config is the result.
        if not etl_config.GRAPHER_ENABLED:
            log.warning(
                "chart.not_upserted",
                catalog_path=self.catalog_path,
                local_config=str(self.local_config_path),
                hint="pass --grapher to upsert it",
            )
            return

        # Upsert to DB
        self.upsert_to_db(owid_env)

        # Build and publish the complete-dataset download package.
        if download_package:
            self.save_download_package(owid_env)

    def save_download_package(self, owid_env: OWIDEnv | None = None) -> None:
        """Build the complete-dataset package (wide CSV + metadata.json + readme.md
        zipped, plus Parquet + metadata.json), publish it to R2, and record where it
        landed in the chart's config so the data page can link to it.

        Called at the end of `save()`, and deliberately *after* `upsert_to_db()`:
        the builder needs the page slug, which grapher assigns when the MDIM row is
        created, and the indicators to be resolvable in the DB. That ordering is why
        the config gets upserted a second time here -- the first upsert necessarily
        happened before there was a package to point at.

        Two kinds of chart are skipped, both because there is no page to attach a
        package to: explorers, which have no `multi_dim_data_pages` row at all, and
        MDIMs that have a row but that nobody has published yet. The
        latter is not an edge case -- 13 of the 59 multidim steps are in that state on a
        staging server -- so it must not fail the step. A chart published later
        gets its package on the next run.
        """
        from etl.viz.chart.download_package import build_download_package_for_chart, resolve_page_slug

        if self._chart_type != "multidim":
            log.info("chart.download_package.skipped_not_multidim", chart_type=self._chart_type)
            return

        if resolve_page_slug(self) is None:
            log.info("chart.download_package.skipped_unpublished", catalog_path=self.catalog_path)
            return

        package = build_download_package_for_chart(self, dest_dir=self.local_download_package_dir)
        self.download_package = package.to_config()

        # Re-export and re-upsert so the local debug config and the DB both carry the
        # package, rather than the version from before it was built.
        self.save_config_local()
        self.upsert_to_db(owid_env or OWID_ENV)

    def upsert_to_db(self, owid_env: OWIDEnv):
        # Single-chart case: no multi-dim page, so we push to the charts table via
        # the chart admin endpoint instead of `/multi-dims/`. The charts/mdims split
        # is legacy — the longer-term goal is one table with grapher handling both
        # (see #6069). Chart mode is decided by the *declared* identity
        # (`chart_config_id`, which `validate_chart_config_id` ties to declared
        # `dimensions: []`), not by `self.dimensions` here: `prune_dimensions()` may
        # have emptied the dimension list of a genuine mdim whose dimensions all had
        # a single choice in use, and such an mdim must not be reclassified.
        if self.chart_config_id is not None:
            if len(self.views) != 1:
                raise ValueError(
                    f"Chart '{self.catalog_path}' declares `chart_config_id` but has "
                    f"{len(self.views)} views. A single chart must have exactly one view."
                )
            from etl.viz.chart.upsert import upsert_single_chart

            upsert_single_chart(self, owid_env)
            return

        if len(self.dimensions) == 0:
            raise ValueError(
                f"Chart '{self.catalog_path}' has no dimensions left but does not declare "
                f"`chart_config_id`. If this is a multidim whose dimensions were dropped because "
                f"each had a single choice in use, pass `prune_dimensions=False` to `save()` to "
                f"keep them. If it is meant to be a single chart, declare `chart_config_id` "
                f"(see `etl chart-config-id --help`)."
            )

        # Replace especial fields URIs with IDs (e.g. sortColumnSlug).
        # TODO: I think we could move this to the Grapher side.
        config = replace_catalog_paths_with_ids(self.to_dict())

        # description_key is a markdown string; a YAML list is authoring sugar
        # and gets converted before the config is stored.
        _convert_description_key_lists(config, context=self.catalog_path)

        # Grapher expects the resolved schema URL under its own key (`grapherConfigSchema`), which
        # it injects as the `$schema` of every view config before migrating it to the latest
        # version. Always send it: without it, Grapher skips those migrations.
        config.pop("grapher_schema", None)
        config["grapherConfigSchema"] = resolve_grapher_schema(self.grapher_schema)

        # The slug is not part of the mdim config; grapher stores it on the mdim row.
        config.pop("slug", None)

        # Convert config from snake_case to camelCase
        config = camelize(config, exclude_keys={"dimensions"})
        # Dimension slugs (and the views' dimension mappings) stay as they are, but the presentation
        # fields are Grapher's (e.g. `notApplicableDescription`).
        for dimension in config.get("dimensions", []):
            if "presentation" in dimension:
                dimension["presentation"] = camelize(dimension["presentation"])

        # Upsert config via Admin API
        admin_api = AdminAPI(owid_env)
        mdim_id = admin_api.put_mdim_config(self.catalog_path, config)["id"]

        if self.slug:
            self._set_mdim_slug_if_missing(admin_api, mdim_id)

        # Link to preview
        log.info(f"PREVIEW: {owid_env.chart_preview(self.catalog_path)}")

    def _set_mdim_slug_if_missing(self, admin_api: AdminAPI, mdim_id: int) -> None:
        """Give the mdim the config's `slug` if it has none yet. Renaming stays an admin act."""
        slug_in_grapher = admin_api.get_mdim(mdim_id)["slug"]
        if not slug_in_grapher:
            admin_api.set_mdim_slug(mdim_id, self.slug)
            log.info("chart.mdim.slug_set", catalog_path=self.catalog_path, slug=self.slug)
        elif slug_in_grapher != self.slug:
            log.warning(
                "chart.mdim.slug_not_applied",
                catalog_path=self.catalog_path,
                slug_in_grapher=slug_in_grapher,
                slug_in_config=self.slug,
                reason="an existing mdim's slug cannot be changed from ETL; rename it in the admin instead",
            )

    def snake_case_slugs(self):
        """
        Convert all slugs in dimensions and views to snake_case format.

        This method ensures that all slugs in `self.dimensions` and `self.views` are in snake_case.
        It validates the format of slugs and raises errors if they do not meet the required criteria.

        Input expectations:
        - `self.dimensions` is a list of `Dimension` objects, each with slugs to be converted.
        - `self.views` is a list of `View` objects, each containing dimension and choice slugs.

        Error conditions:
        - Raises `ValueError` if a slug does not match the snake_case format.
        - Raises `ValueError` if a dimension or choice slug is not found in the mappings.
        """

        def _validated_underscore(text):
            if text == "":
                text = "na"
            else:
                text = underscore(text)
            # Validate that the text contains only lowercase letters and underscores
            if not re.match(r"^[a-z][a-z0-9_]*$|^_[a-z0-9][a-z0-9_]*$", text):
                raise ValueError(
                    f"Text '{text}' must start with a lowercase letter or underscore followed by at least one alphanumeric character, and contain only lowercase letters, digits, and underscores."
                )
            return text

        # 1) Build mappings
        dimension_choices = self.dimension_choices_in_use()
        dimension_mapping = {slug: _validated_underscore(slug) for slug in dimension_choices.keys()}
        choice_mapping = {
            dim_slug: {
                choice_slug: _validated_underscore(choice_slug)
                for choice_slug in choice_slugs
                if choice_slug is not None
            }
            for dim_slug, choice_slugs in dimension_choices.items()
        }

        # 2) Check that all mappings are not repeated (dimension_mapping)
        # Check that all dimension slugs are unique and raise error with duplicates
        def ensure_unique(mapping: dict[str, str], mapping_name: str):
            if len(set(mapping.values())) != len(mapping):
                duplicates = [
                    slug for slug, count in pd.Series(list(mapping.values())).value_counts().items() if count > 1
                ]
                raise ValueError(
                    f"Duplicate {mapping_name} slugs found: {duplicates}\n\n (note: if 'na', source could be in empty slug)"
                )

        ensure_unique(dimension_mapping, "dimension")
        for dim_slug, choices in choice_mapping.items():
            ensure_unique(choices, f"choice slugs for dimension {dim_slug}")

        # 3) Snake case all slugs in dimensions + choices
        for dim in self.dimensions:
            ## Choice slug
            for choice in dim.choices:
                assert choice.slug in choice_mapping[dim.slug], "Choice slug not found in mapping!"
                choice.slug = choice_mapping[dim.slug][choice.slug]
            ## Dimension slug
            assert dim.slug in dimension_mapping, "Dimension slug not found in mapping!"
            dim.slug = dimension_mapping[dim.slug]
            ## Presentation: choice_slug_true
            if dim.presentation and dim.presentation.choice_slug_true:
                # Check if the choice slug is in the mapping
                if dim.presentation.choice_slug_true not in choice_mapping[dim.slug]:
                    raise ValueError(
                        f"Choice slug {dim.presentation.choice_slug_true} not found in mapping for dimension {dim.slug}!"
                    )
                # Set the new slug
                dim.presentation.choice_slug_true = choice_mapping[dim.slug][dim.presentation.choice_slug_true]

        # 4) Snake case all slugs in views based on the mapping from 1. Raise error if any slug is not found in the mapping.
        for view in self.views:
            view_dimensions = {}
            for dim_slug, choice_slug in view.dimensions.items():
                if dim_slug not in dimension_mapping:
                    raise ValueError(f"Dimension slug {dim_slug} not found in mapping!")
                # The dimension doesn't apply to the view.
                if choice_slug is None:
                    view_dimensions[dimension_mapping[dim_slug]] = None
                    continue
                if choice_slug not in choice_mapping[dim_slug]:
                    raise ValueError(f"Choice slug {choice_slug} not found in mapping for dimension {dim_slug}!")
                # Set the new slugs
                view_dimensions[dimension_mapping[dim_slug]] = choice_mapping[dim_slug][choice_slug]
            # Update dimensions
            view.dimensions = view_dimensions

    def to_dict(self, encode_json: bool = False, drop_definitions: bool = True) -> dict[str, Any]:  # ty: ignore
        dix = super().to_dict(encode_json=encode_json)
        if drop_definitions:
            dix = {k: v for k, v in dix.items() if k not in {"_definitions", "definitions"}}
        return dix

    def get_dimension(self, slug: str) -> Dimension:
        """Return the `Dimension` object whose slug matches `slug`.

        Use this when you need the full dim (choices + presentation + metadata).
        Raises ``ValueError`` if no dim with that slug exists.

        Example:

            >>> dim = c.get_dimension("sex")
            >>> dim.choice_slugs
            ['female', 'male']
        """
        for dim in self.dimensions:
            if dim.slug == slug:
                return dim
        raise ValueError(f"Dimension {slug} not found in dimensions!")

    def get_choice_names(self, dimension_slug: str) -> dict[str, str]:
        """Return a `{choice_slug: choice_name}` map for one dimension.

        Convenience for looking up the human-readable choice names declared on
        the dim. Raises ``ValueError`` if `dimension_slug` is unknown.

        Example:

            >>> c.get_choice_names("sex")
            {'female': 'Female', 'male': 'Male'}
        """
        dimension = self.get_dimension(dimension_slug)
        choice_names = {}
        for choice in dimension.choices:
            choice_names[choice.slug] = choice.name
        return choice_names

    def validate_views_with_dimensions(self):
        """Validates that dimensions in all views are valid:

        - TODO: The dimension slugs in all views are defined.
        - The dimension choices in all views are defined, or `None` if the dimension doesn't apply to the view.
        - Only the dimensions to the left of a dimension decide whether it applies (see
          `validate_not_applicable_dimensions`).
        """
        # Get all dimension and choice slugs
        dix = {dim.slug: dim.choice_slugs for dim in self.dimensions}

        # Iterate over all views and validate dimensions and choices
        for view in self.views:
            for dim_slug, choice_slugs in dix.items():
                # Check that dimension is defined in the view!
                assert dim_slug in view.dimensions, (
                    f"Dimension {dim_slug} not found in dimensions! Use `None` if it doesn't apply to the view. View:\n{yaml_dump(view.to_dict())}"
                )
                # Check that choices defined in the view are valid!
                choice = view.dimensions[dim_slug]
                assert choice is None or choice in choice_slugs, (
                    f"Choice {choice} not found for dimension {dim_slug}! View: {view.to_dict()}; Available choices: {choice_slugs}"
                )

        self.validate_not_applicable_dimensions()

    def validate_not_applicable_dimensions(self):
        """Validate the dimensions that are `None` (don't apply) in some views.

        Grapher rejects (and ETL checks here, to fail before the upload):

        - A dimension that is `None` in every view: remove it instead.
        - A dimension whose applicability isn't decided by the dimensions to its left: views with the same
          choices for all dimensions left of it must either all have it `None` or none of them. Readers can't
          pick "doesn't apply", so this is what makes the views with `None` reachable. Moving the dimension
          to the right of the dimensions that decide it usually fixes this.
        """
        if not self.views:
            return

        # Explorers don't support dimensions that don't apply.
        if self._chart_type == "explorer":
            for view in self.views:
                not_applicable = [slug for slug, choice in view.dimensions.items() if choice is None]
                if not_applicable:
                    raise ValueError(
                        f"Explorers don't support dimensions that don't apply to a view (`None`), found {not_applicable} in view {view.dimensions}."
                    )
            return

        errors = []
        dimension_slugs = [dim.slug for dim in self.dimensions]
        for index, slug in enumerate(dimension_slugs):
            if all(view.dimensions.get(slug) is None for view in self.views):
                errors.append(f"Dimension '{slug}' is None in every view. Remove it instead.")
                continue
            left_slugs = dimension_slugs[:index]
            applies_by_left_choices: dict[tuple, set[bool]] = defaultdict(set)
            for view in self.views:
                left_choices = tuple(view.dimensions.get(s) for s in left_slugs)
                applies_by_left_choices[left_choices].add(view.dimensions.get(slug) is not None)
            for left_choices, applies in applies_by_left_choices.items():
                if len(applies) > 1:
                    context = dict(zip(left_slugs, left_choices))
                    errors.append(
                        f"Dimension '{slug}' is None in only some of the views with {context}. Whether a dimension "
                        f"applies must be decided by the dimensions to its left, so move '{slug}' to the right of "
                        f"the dimensions that decide it."
                    )
        if errors:
            shown = errors[:10]
            more = f"\n...and {len(errors) - len(shown)} more." if len(errors) > len(shown) else ""
            raise ValueError(f"Invalid view dimensions in {self.catalog_path}:\n" + "\n".join(shown) + more)

    def validate_schema(self, schema_path: str | Path | None = None):
        """Validate class against schema."""
        if schema_path is None:
            schema_path = self.schema_path
        with open(schema_path) as f:
            s = f.read()

            # Add "file://" prefix to "dataset-schema.json#"
            # This is needed to activate file handler below. Unfortunately, fastjsonschema does not
            # support file references out of the box
            s = s.replace("dataset-schema.json#", "file://dataset-schema.json#")
            s = s.replace("definitions.json#", "file://definitions.json#")

            schema = json.loads(s)

        # file handler for file:// URIs
        def file_handler(uri):
            # Remove 'file://' prefix and build local path relative to the schema file
            local_file = SCHEMAS_DIR / Path(uri.replace("file://", "")).name
            with local_file.open() as f:
                return json.load(f)

        # Pass custom format for date validation
        # NOTE: we use fastjsonschema because schema uses multiple $ref to an external schema.
        #   python-jsonschema doesn't cache external resources and is extremely slow. It should be
        #   possible to speed it up by pre-loading schema and inserting it dynamically if
        #   fastjsonschema becomes hard to maintain.
        validator = fastjsonschema.compile(
            schema,
            handlers={"file": file_handler},
            formats={"date": r"^\d{4}-\d{2}-\d{2}$"},
        )

        try:
            validator(self.to_dict())  # ty: ignore
        except fastjsonschema.JsonSchemaException as e:
            raise ValueError(f"Config validation error: {e.message}")  # ty: ignore

    def indicators_in_use(self, tolerate_extra_indicators: bool = False):
        # Get all indicators used in all views
        indicators = []
        for view in self.views:
            indicators.extend(view.indicators_used(tolerate_extra_indicators))

        # Make sure indicators are unique
        indicators = list(set(indicators))

        return indicators

    def check_duplicate_views(self):
        """Check for duplicate views in the chart."""
        check_duplicate_views(self.views)

    def sort_choices(self, slug_order: dict[str, list[str] | Callable]):
        """Sort choices based on the given order."""
        not_expected = set(slug_order).difference(self.dimension_slugs)
        if not_expected:
            raise ValueError(
                f"Dimension slug{'s' if len(not_expected) > 1 else ''} {not_expected} not found in dimensions! Available dimensions are: {self.dimension_slugs}"
            )

        for dim in self.dimensions:
            if dim.slug in slug_order:
                dim.sort_choices(slug_order[dim.slug])

    def sort_views_based_on_dimensions(self):
        priority_order = self.dimension_choices

        def sort_key(view):
            # For each dimension, get the index in the priority list
            return tuple(
                priority_order[dim].index(view.dimensions.get(dim, ""))
                if view.dimensions.get(dim, "") in priority_order[dim]
                else float("inf")
                for dim in priority_order
            )

        self.views = sorted(self.views, key=sort_key)

    def sort_views_with_default_first(self):
        # If default dimensions are specified, move that view to the front
        if not self.default_dimensions:
            return

        # Find the default view
        default_view = None
        for view in self.views:
            # Check if this view matches exactly the default dimensions
            if view.dimensions.keys() == self.default_dimensions.keys() and all(
                view.dimensions[dim] == choice for dim, choice in self.default_dimensions.items()
            ):
                default_view = view
                break

        # If no matching view was found, show available options and raise error
        if not default_view:
            df = pd.DataFrame([v.dimensions for v in self.views])
            dimensions_str = "\n".join([f"{k}: {v}" for k, v in self.default_dimensions.items()])
            raise ValueError(
                f"No view matches dimensions:\n\n{dimensions_str}\n\n"
                f"Available dimensions in views are:\n\n{df.to_string()}"
            )

        # Move the default view to the front
        self.views.remove(default_view)
        self.views.insert(0, default_view)

    def validate_choice_uniqueness(self):
        """Validate that all choice names (and slugs) are unique."""
        for dim in self.dimensions:
            dim.validate_choice_names_unique()
            dim.validate_choice_slugs_unique()

    def validate_dimension_uniqueness(self):
        """Validate that all choice names (and slugs) are unique."""
        slugs = set()
        for dim in self.dimensions:
            # Check if slug was already seen
            if dim.slug in slugs:
                raise DuplicateValuesError(
                    f"Dimension slug '{dim.slug}' is not unique! Found in dimensions: {self.dimensions}"
                )

            # Add slug to set
            slugs.add(dim.slug)

    def validate_dimension_slugs_not_grapher_query_params(self):
        """Validate that no dimension slug collides with a query param reserved by Grapher.

        Dimension choices are encoded as query params on multidim/explorer pages (e.g.
        ``?sex=female``), in the same URL where Grapher reads its own params (``time``,
        ``country``, ``tab``, ...). A colliding slug would break one or the other.

        Slugs are compared in their snake_case form, since that is what `save()` persists
        and what ends up in the URL (e.g. a slug "Time" would be saved as "time").
        """
        for dim in self.dimensions:
            slug = underscore(dim.slug)
            if slug in GRAPHER_RESERVED_QUERY_PARAMS:
                raise ValueError(
                    f"Dimension slug '{slug}' in chart '{self.catalog_path}' collides with a query param "
                    f"reserved by Grapher. Rename the dimension slug. Reserved names: "
                    f"{sorted(GRAPHER_RESERVED_QUERY_PARAMS)}"
                )

    def validate_indicators_are_from_dependencies(self, indicators):
        """Validate that the provided indicators are from tables in datasets specified in the charts dependencies."""
        deps = {dep.split("://", 1)[-1] if "://" in dep else dep for dep in self.dependencies}
        for indicator in indicators:
            if not any(indicator.startswith(f"{dep}/") for dep in deps):
                raise ValueError(f"Indicator {indicator} is not covered by any dependency: {deps}")
        return True

    def validate_topic_tags(self):
        """Ensure that at least one topic tag is set. Required for search."""
        if not self.topic_tags:
            raise ValueError(
                f"Chart '{self.catalog_path}' must have at least one topic tag. Add 'topic_tags' to your config YAML."
            )

    def validate_title(self):
        """`title.title` is required for mdim charts (the data page renders empty `<h1>` otherwise)."""
        # Only multidims render a data page that needs a top-level title. Explorers manage their
        # own title, and single charts (`dimensions: []`) have no data page.
        if self._chart_type != "multidim":
            return
        if not self.dimensions:
            return
        if not self.title or not self.title.get("title"):
            raise ValueError(
                f"Chart '{self.catalog_path}' is a multidim (has dimensions) but is missing "
                "a top-level `title.title`. Add it to your config YAML."
            )

    def validate_chart_config_id(self):
        """`chart_config_id` is required for — and only valid on — single charts.

        A single chart's identity in grapher is its config UUID (`charts.configId`), and the
        ETL config YAML has to declare it: for a chart that already exists, look up its UUID;
        for a new chart, mint one. Without it we couldn't tell "push this config to that chart"
        apart from "create yet another chart".
        """
        # Only multidims can be single charts (`dimensions: []`); explorers are always multi-view.
        if self._chart_type != "multidim":
            return

        if self.dimensions:
            # An mdim is identified by its catalog path (`multi_dim_data_pages.catalogPath`).
            if self.chart_config_id:
                raise ValueError(
                    f"Chart '{self.catalog_path}' declares `chart_config_id` but has dimensions. "
                    "That field identifies a single chart; mdims are identified by their catalog path. "
                    "Remove it."
                )
            return

        if not self.chart_config_id:
            raise ValueError(
                f"Chart '{self.catalog_path}' is a single chart (`dimensions: []`) but is missing "
                "a top-level `chart_config_id`. It is the chart's identity in grapher (`charts.configId`) "
                "and must be declared in the config YAML. `etl chart-config-id` writes it for you:\n"
                "  - for a chart that already exists: "
                "`etl chart-config-id lookup <config file> --slug <slug>`;\n"
                "  - for a brand-new chart: `etl chart-config-id new <config file>`."
            )

        # The UUID is used verbatim as the lookup key in
        # `PUT /charts/by-config/:uuid/etlConfig` and stored as a CHAR(36), so it has to be
        # in canonical lower-case dashed form. `uuid.UUID()` alone is too lenient — it happily
        # parses '{...}', 'urn:uuid:...', undashed hex and upper case, none of which would
        # match the chart we mean to target: the endpoint would create a *new* chart instead.
        if not isinstance(self.chart_config_id, str):
            raise ValueError(
                f"Chart '{self.catalog_path}' has an invalid `chart_config_id` "
                f"({self.chart_config_id!r}): expected a UUID string, got {type(self.chart_config_id).__name__}. "
                "Quote it in the config YAML."
            )
        try:
            parsed = uuid.UUID(self.chart_config_id)
        except ValueError:
            raise ValueError(
                f"Chart '{self.catalog_path}' has an invalid `chart_config_id` "
                f"('{self.chart_config_id}'): expected a UUID."
            ) from None
        if str(parsed) != self.chart_config_id:
            raise ValueError(
                f"Chart '{self.catalog_path}' has a non-canonical `chart_config_id` "
                f"('{self.chart_config_id}'). Grapher stores and matches it as a lower-case dashed "
                f"UUID, so write it exactly as '{parsed}'."
            )
        if parsed.version != 7:
            # Every chart config UUID grapher has ever generated is a UUIDv7, so a different
            # version means the value probably didn't come from grapher (or from
            # `new_chart_config_id`). Not fatal — the upsert would just create a new chart —
            # but almost always a sign the wrong UUID was pasted in.
            log.warning(
                "chart.chart_config_id.not_uuid7",
                catalog_path=self.catalog_path,
                chart_config_id=self.chart_config_id,
                version=parsed.version,
                message=(
                    "`chart_config_id` is not a UUIDv7. Grapher generates v7 UUIDs for chart "
                    "configs — double-check this is the intended chart's `charts.configId`."
                ),
            )

    def validate_slug(self):
        """`slug` is required for single charts, since grapher cannot create a chart without one."""
        if self._chart_type != "multidim" or self.dimensions:
            return
        if not self.slug:
            raise ValueError(
                f"Chart '{self.catalog_path}' is a single chart (`dimensions: []`) but is missing a "
                "top-level `slug`, the chart's public URL. For a chart that already exists, use its "
                "current slug; for a new one, preferably the step's short name with dashes."
            )

    def validate_presentation(self):
        """`presentation` sets the kind of multidim page, so a single chart can't carry it.

        A single chart is pushed as a regular grapher chart, which has no such field: it would
        silently do nothing. Explorers reject it on construction.
        """
        if self.presentation is not None and self._chart_type == "multidim" and not self.dimensions:
            raise ValueError(
                f"Chart '{self.catalog_path}' is a single chart (`dimensions: []`) but declares a top-level "
                "`presentation`, which only applies to multidims. Remove it."
            )

    def validate_default_selection(self):
        """Warn per-view when a non-map-only view has no entity-selection fallback.

        Top-level `default_selection` and per-view `selectedEntityNames` are independent
        fallbacks; a view is only ill-defined when neither is set AND the view actually
        renders a chart tab (line/bar/scatter/etc.) where the selection matters.
        """
        # Explorers manage their own entity selection; this fallback check is mdim-only.
        if self._chart_type != "multidim":
            return
        if not self.dimensions:
            return
        if self.default_selection:
            return
        for view in self.views:
            view_config = view.config or {}
            chart_types = view_config.get("chartTypes")
            is_map_only = chart_types == [] and view_config.get("tab") == "map"
            if is_map_only:
                continue
            if view_config.get("selectedEntityNames"):
                continue
            log.warning(
                "chart.missing_default_selection",
                catalog_path=self.catalog_path,
                view_dimensions=view.dimensions,
                message=(
                    "View has chart tabs but no entity selection — set `default_selection` "
                    "at the chart level or `selectedEntityNames` on this view."
                ),
            )

    def validate_grouped_views(self):
        for view in self.views:
            if view.is_grouped:
                sanity_check_grouped_view(view)

    def warn_on_view_schema_overrides(self):
        """Warn when a view config carries its own `$schema`, shadowing `grapher_schema`.

        Grapher applies the chart pin as `{$schema: grapherConfigSchema, **view.config}`, so a
        view's own `$schema` wins — and it is far less visible than the chart pin on line 1 of
        the config YAML. That combination has bitten us before: a config pinned at an old version
        while its body used fields from a newer one, so Grapher ran migrations over a config they
        were never meant to touch. Pin the chart instead.

        Skipped for explorers: they have no chart-level pin to shadow (see
        `Explorer.__post_init__`), so a `$schema` in an explorer view config overrides nothing.
        """
        if self._chart_type == "explorer":
            return

        overrides = defaultdict(int)
        for view in self.views:
            config = view.config
            if isinstance(config, dict) and "$schema" in config:
                overrides[config["$schema"]] += 1

        for schema, n_views in sorted(overrides.items()):
            log.warning(
                f"Chart '{self.catalog_path}': {n_views} view(s) set `$schema` in their config "
                f"({schema}), which overrides the chart-level `grapher_schema` "
                f"({resolve_grapher_schema(self.grapher_schema)}). Remove it and pin the whole "
                "chart with the top-level `grapher_schema` field instead."
            )

    def validate_grapher_schema_pinned(self):
        """Fail when an mdim or single chart pins no schema version.

        The pin has to live in the config, because it is the only record of what the view configs
        were authored against: without one, the version Grapher is told about is whatever
        `DEFAULT_GRAPHER_SCHEMA` is on the day the step runs, which (a) claims the config is already current, so a
        config written against an older schema skips migration, and (b) silently changes the next
        time the step runs after a version bump. `multidim-schema.json` requires the field, which
        catches every authored config; this re-check covers charts built without schema
        validation or assembled field-by-field in Python.

        Explorers are exempt — they reach Grapher through the legacy TSV path, which has no
        equivalent of `grapherConfigSchema`, and `Explorer.__post_init__` rejects the field.
        """
        if self._chart_type == "explorer":
            return

        if self.grapher_schema is None:
            raise ValueError(
                f"Chart '{self.catalog_path}' pins no `grapher_schema`. Add a top-level "
                "`grapher_schema` to the config YAML recording the version its view configs were "
                f'authored against — `grapher_schema: "{DEFAULT_GRAPHER_SCHEMA_VERSION}"` for a '
                f"config written today (quoted: an unquoted `{DEFAULT_GRAPHER_SCHEMA_VERSION}` is YAML octal)."
            )

    def validate_description_keys(self):
        """Fail on a view whose `description_key` list cannot be real content.

        MDIMs convert these lists into a markdown string on upsert, and explorers skip
        that conversion altogether (they override `upsert_to_db`), so neither path
        noticed a corrupted value. `grapher_checks` doesn't help either: it only runs
        from `create_dataset`, never for `viz://` steps.
        """
        for view in self.views:
            metadata = view.metadata
            if metadata is None:
                continue
            description_key = metadata.get("description_key")
            if isinstance(description_key, list):
                validate_description_key_list(
                    _flatten_description_key(description_key),
                    context=f"{self.catalog_path}, view {view.dimensions}",
                )

    def prune_dimensions(self):
        """Remove dimension if only one of its choice is in use."""
        # Get all dimension choices in use
        all_occurrences = self.dimension_choices_in_use()

        # Remove those not in use
        for dim in self.dimensions:
            if len(all_occurrences[dim.slug]) == 1:
                # Remove from dimensions
                self.dimensions.remove(dim)
                # Remove from views
                for view in self.views:
                    if dim.slug in view.dimensions:
                        del view.dimensions[dim.slug]

    def prune_dimension_choices(self, dimension_slugs: list[str] | None = None):
        """Remove all dimension choices that are not used in any view.

        Args:
            dimension_slugs: If provided, only prune choices for these dimensions.
                If None, prune choices for all dimensions.
        """
        all_occurrences = self.dimension_choices_in_use()

        # Remove those not in use
        for dim in self.dimensions:
            if dimension_slugs is not None and dim.slug not in dimension_slugs:
                continue
            dim.choices = [choice for choice in dim.choices if choice.slug in all_occurrences.get(dim.slug, set())]

    def rename_choice_slug(
        self,
        dimension_slug: str,
        old_slug: str,
        new_slug: str,
        dedup_slug: Literal["inherit", "overwrite"] | None = None,
    ) -> None:
        """Rename a choice slug across views AND the dim's ``choices`` list.

        Use this when a build-time helper slug (e.g. ``_intra_int``) needs to be
        rewritten to its canonical form before save, or when consolidating
        multiple slugs into one (provided other dim coords keep the affected
        views distinct).

        **Hard rule (always enforced)**
            After the rename, no two views may share the same set of dim
            coordinates. Duplicate coordinates are a data-integrity violation
            and cannot be bypassed via ``dedup_slug``.

        **Soft rule (opt-in via ``dedup_slug``)**
            If ``new_slug`` is already declared on the dim — either in use by
            views or just sitting in ``dim.choices`` — the call fails by
            default. Set ``dedup_slug`` to opt in and pick whose choice config
            survives:

            - ``"inherit"``: keep the existing ``new_slug`` DimensionChoice
              (its name/description/group). Drop the old-slug entry.
            - ``"overwrite"``: relabel the existing ``new_slug``
              DimensionChoice with the config of ``old_slug``. Drop the
              old-slug entry.

        Args:
            dimension_slug: The dim whose choice should be renamed. Must exist.
            old_slug: The current slug. Must be declared on the dim. If no view
                references it, the call still updates the dim entry (no-op on
                views).
            new_slug: The replacement slug.
            dedup_slug: ``None`` (default — fail if ``new_slug`` is already
                declared), ``"inherit"``, or ``"overwrite"``. See "Soft rule"
                above.

        Example:
            >>> # Consolidate a helper slug into the canonical one
            >>> c.rename_choice_slug(
            ...     "conflict_type", "_intra_int", "intrastate_conflicts",
            ...     dedup_slug="inherit",
            ... )
        """
        dim = self.get_dimension(dimension_slug)

        declared = {ch.slug: ch for ch in dim.choices}
        if old_slug not in declared:
            raise ValueError(
                f"Cannot rename '{old_slug}' on dimension '{dimension_slug}': "
                f"old slug is not declared on the dim. "
                f"Declared choices: {sorted(declared)}"
            )

        if old_slug == new_slug:
            return

        # Hard rule: simulate the rename and reject any duplicate view
        # coordinates. Runs first, before any state mutation.
        seen: dict[tuple, dict[str, str | None]] = {}
        for view in self.views:
            coords = dict(view.dimensions)
            if coords.get(dimension_slug) == old_slug:
                coords[dimension_slug] = new_slug
            key = tuple(sorted(coords.items()))
            if key in seen:
                raise ValueError(
                    f"Cannot rename '{old_slug}' → '{new_slug}' on dimension "
                    f"'{dimension_slug}': the result would contain duplicate "
                    f"views with dim coordinates {coords}."
                )
            seen[key] = coords

        # Soft rule: `new_slug` already declared on dim (in use or not) →
        # require explicit `dedup_slug`.
        if new_slug in declared:
            if dedup_slug is None:
                raise ValueError(
                    f"Cannot rename '{old_slug}' → '{new_slug}' on dimension "
                    f"'{dimension_slug}': the new slug is already declared on "
                    f"the dim. Pass `dedup_slug='inherit'` to keep the "
                    f"existing '{new_slug}' config, or "
                    f"`dedup_slug='overwrite'` to replace it with the config "
                    f"of '{old_slug}'."
                )
            if dedup_slug not in ("inherit", "overwrite"):
                raise ValueError(f"`dedup_slug` must be 'inherit' or 'overwrite' (got {dedup_slug!r}).")
            if dedup_slug == "overwrite":
                # Copy old's metadata onto the existing new-slug choice,
                # preserving the new entry's position in dim.choices.
                old_choice = declared[old_slug]
                new_choice = declared[new_slug]
                new_choice.name = old_choice.name
                new_choice.description = old_choice.description
                new_choice.group = old_choice.group
            # Both modes: drop the old-slug entry; the new-slug entry stays.
            dim.choices = [ch for ch in dim.choices if ch.slug != old_slug]
        else:
            # Simple rename: mutate the old choice's slug in place so its
            # position and metadata carry forward.
            declared[old_slug].slug = new_slug

        # Rewrite views referencing the old slug.
        for view in self.views:
            if view.dimensions.get(dimension_slug) == old_slug:
                view.dimensions[dimension_slug] = new_slug

    @property
    def dimension_slugs(self) -> list[str]:
        """Return the dim slugs in declared order.

        Example:

            >>> c.dimension_slugs
            ['sex', 'age', 'cause']
        """
        return [dim.slug for dim in self.dimensions]

    @property
    def dimension_choices(self) -> dict[str, list[str]]:
        """Return choice slugs **declared** on each dim, regardless of view use.

        Reflects what's configured in the dim's ``.choices`` list (e.g. from
        the YAML). Compare with :meth:`dimension_choices_in_use` for the
        runtime "actually referenced by a view" subset.

        Example:

            >>> c.dimension_choices
            {'sex': ['female', 'male'], 'age': ['0-4', '5-9', '10-14']}
        """
        return {dim.slug: [choice.slug for choice in dim.choices] for dim in self.dimensions}

    def dimension_choices_in_use(self) -> dict[str, set[str | None]]:
        """Return choice slugs **actually used** by at least one view, per dim.

        Includes `None` for a dim that doesn't apply to some views.

        Walks every view's ``view.dimensions`` and aggregates the values into
        a set per dim. Useful for "is X still referenced anywhere?" checks
        after grouping / dropping views. Compare with :attr:`dimension_choices`
        for the declared (possibly-unused) set.

        Example:

            >>> c.dimension_choices_in_use()
            {'sex': {'female', 'male'}, 'age': {'0-4', '5-9'}}
        """
        from collections import defaultdict

        # Get all dimension choices in use
        all_occurrences = defaultdict(set)

        for view in self.views:
            for key, value in view.dimensions.items():
                all_occurrences[str(key)].add(value)

        return dict(all_occurrences)

    def drop_views(
        self,
        dimensions: dict[str, list[str | None] | str | None] | list[dict[str, list[str | None] | str | None]],
    ):
        """Remove views that have any set of dimensions that can be generated from the given in `dimensions`.

        The argument `dimension` can be either a dictionary or a list of dictionaries. Each dictionary represents a set of dimension filters to drop. The keys are the dimension slugs, and the values are either a list of choices or a single choice.

        Depending on the structure of `dimensions`, you can define ANDs and ORs operations. Read the documentation below for examples.

        Args:
            dimensions (dict[str, list[str] | str]): Dictionary with the dimensions to drop. The keys are the dimension slugs, and the values are either a list of choices or a single choice.
                    - Example 1: `dimensions = {"sex": "female"}`.
                        Drop all views that have "female" in dimension sex.
                    - Example 2: `dimensions = {"age": ["0-4", "5-9"]}`.
                        Drop all views that have "0-4" OR "5-9" in dimension age.
                    - Example 3: `dimensions = {"age": ["0-4", "5-9"], "sex": ["female", "male"]}`.
                        Drop all views that have ("0-4" OR "5-9" in dimension age) AND ("female" OR "male" in dimension "sex"). The rest is kept.
                    - Example 4: `dimensions = [{"sex": "female", "age": "0-4"}, {"sex": "male", "age": "5-9"}]`.
                        Drop all views that have { ("0-4" in dimension "age") AND ("female" in dimension "sex") } OR { ("5-9" in dimension "age") AND ("male" in dimension "sex") }
        """
        # Get dimensions in use, and list of dimension slugs (ordered, used for key-identifying views)
        dimensions_available = self.dimension_choices_in_use()

        # Make sure we are dealing with a list
        if isinstance(dimensions, dict):
            dimensions = [dimensions]

        # Validate that all dimension slugs in the filter are valid
        valid_slugs = set(dimensions_available.keys())
        for dim_filter in dimensions:
            invalid_slugs = set(dim_filter.keys()) - valid_slugs
            if invalid_slugs:
                raise ValueError(
                    f"Invalid dimension slug{'s' if len(invalid_slugs) > 1 else ''} {invalid_slugs} in drop_views filter. "
                    f"Valid dimension slugs are: {list(valid_slugs)}"
                )

        # Get list of dimension arrangements to drop: Iterate over each dimension filter, and obtain explicit filter.
        dimensions_drop = []
        for dimensions_ in dimensions:
            dimensions_drop_ = get_complete_dimensions_filter(dimensions_available, dimensions_)
            dimensions_drop.extend(dimensions_drop_)
        dimensions_drop = unique_records(dimensions_drop)

        # Function to get key for each view
        dimensions_order = list(dimensions_available.keys())

        def _get_view_key(dimension_choices: dict[str, str]):
            return tuple(dimension_choices[dim] for dim in dimensions_order)

        # Convert the list to set of IDs. Each element in the set identifies a dimension arrangement by a tuple with the choices.
        drop_keys = {_get_view_key(dimension_drop) for dimension_drop in dimensions_drop}

        # Iterate over all views and drop those that match the given dimensions
        new_views = []
        for view in self.views:
            key = _get_view_key(view.dimensions)
            if key not in drop_keys:
                new_views.append(view)
        self.views = new_views

    def group_views(
        self,
        groups: list[GroupViewsConfig],  # Also accepts list[dict[str, Any]] for backward compatibility
        drop_dimensions_if_single_choice: bool = True,
        params: dict[str, Any] | None = None,
    ):
        """Group views into new ones.

        Group views in a single view to show an aggregate view combining multiple choices for a given dimension. It takes all the views where the `dimension` choice is one of `choices` and groups them together to create a new one.

        Args:
            groups (list[GroupViewsConfig]): List of group configurations with the following keys:
                    - dimension: str
                        Slug of the dimension that contains the choices to group.
                    - choices: list[str]
                        Slugs of the choices to group. If none, all choices are used!
                    - choice_new_slug: str
                        The slug for the newly created choice. If the MDIM config file doesn't specify a name, it will be the same as the slug.
                    - view_config: Optional[dict[str, Any]], default=None
                        The view config for the new choice. E.g. useful to tweak the chart type.
                    - view_metadata: Optional[dict[str, Any]], default=None
                        The metadata for the new view. Useful to tweak the metadata around the chart in a data page (e.g. description key, etc.)
                    - replace: Optional[bool], default=False
                        If True, the original choices will be removed and replaced with the new choice. If False, the original choices will be kept and the new choice will be added.
                    - overwrite_dimension_choice: Optional[bool], default=False
                        If True and `choice_new_slug` already exists as a `choice` in `dimension`, views created here will overwrite those already existing if there is any collision.
            drop_dimensions_if_single_choice (bool):
                If True, drop dimensions that always have one choice in use. A dropdown (or dimension) that always is set to a constant value is not really useful, and hence we drop it by default. Default: True. To keep the dropdown, even if just with one option, set this to False.
            params (dict[str, Any]):
                Optional parameters to pass to the config and metadata. Keys of the dictionary are the parameter names, and values can either be strings or callables. NOTE: Callables must have one argument, which should be the grouped view. See Example 2 below for more details.

        Example 1:
        ----------

        Suppose you have two dimensions

        - sex: 'female', 'male'
        - age: '0-4', '5-9', '10-14'

        Each view shows a single timeseries. Now, you now want to create a new view, with sex="combined", where the user can observe both timeseries (female and male) in a single view. Hence you'd end up with the following choices:

            sex: 'female', 'male', 'combined'
            age: '0-4', '5-9', '10-14'


        In this example, you should use method arguments as `dimension="sex"`, `choices=["female", "male"]`, and `choice_new_slug="combined"`.

        Example 2:
        ----------
        Sometimes, you may want to define config for the new views. In the example above, you have generated new views for male+female in three different age brackets. Suppose that you want to set the titles each of the three new views: "Population of people aged 0-4", "Population of people aged 5-9", and "Population of people aged 0-4 and 5-9", respectively.

        You can programmatically do this with `view_config` and `params` (see code snippets below). Basically, you need to define a title template in `view_config`, and then pass the parameters in `params`. The template will be filled with the values in `params`.

        ```python
        c.group_views(
            groups=[
                {
                    "dimension": "sex",
                    "view_config": {
                        "title": "Population of people aged {age}",
                    }
                }
            ],
            params={
                "age": "0-4",
            }
        )
        ```

        You can also use a function to dynamically generate a parameter:

        ```python
        c.group_views(
            groups=[
                {
                    "dimension": "sex",
                    "view_config": {
                        "title": "Population of people aged {age}",
                    },
                }
            ],
            "params": {
                "age": lambda view: view.dimensions["age"],
            },
        )
        ```
        """

        def _ensure_choices(group, dimension):
            # Get choice slugs
            if "choices" not in group:
                return self.get_dimension(dimension).choice_slugs
            else:
                if not isinstance(group["choices"], list):
                    raise TypeError("`choices` must be a list!")
                return group["choices"]

        new_views_all: list[_GroupedViewsEntry] = []
        for group in groups:
            # Get dimension slug
            assert "dimension" in group, "Dimension must be provided!"
            dimension = group["dimension"]
            # Resolve the list of original choices to group. We snapshot this
            # *before* adding `choice_new_slug` to the dim below, because the
            # `replace`-pass at the end needs the pre-mutation list. Otherwise,
            # when callers omit `choices` (which is documented to mean "group
            # every choice on the dim"), `_ensure_choices` would later return
            # the dim's choices *including* the just-added new slug, and the
            # replace pass would delete the very views it just created.
            choices = list(_ensure_choices(group, dimension))

            # Get new choice slug
            assert "choice_new_slug" in group, "Dimension must be provided!"
            choice_new_slug = group["choice_new_slug"]

            # Config of new views
            view_config = group.get("view_config")
            view_metadata = group.get("view_metadata")

            # Sanity checks
            self._sanity_check_view_grouping(
                dimension=dimension,
                choices=choices,
                choice_new_slug=choice_new_slug,
            )

            # Create new views
            new_views_ = self.create_new_grouped_views(
                dimension=dimension,
                choices=choices,
                choice_new_slug=choice_new_slug,
                view_config=view_config,
                view_metadata=view_metadata,
                params=params,
            )
            new_views_all.append(
                {
                    "overwrite": group.get("overwrite_dimension_choice", False),
                    "views": new_views_,
                    "dimension": dimension,
                    "choice_new": choice_new_slug,
                    # Capture the resolved choices and replace flag here so the
                    # post-grouping `replace`-pass uses the pre-mutation values.
                    "choices": choices,
                    "replace": group.get("replace", False),
                }
            )

            # Add dimensions. TODO: Use combine_dimensions instead?
            for dim in self.dimensions:
                if (dim.slug == dimension) and (choice_new_slug not in dim.choice_slugs):
                    new_choice = DimensionChoice(
                        slug=choice_new_slug,
                        name=choice_new_slug,
                    )
                    # Add new choice to dimension
                    dim.choices.append(new_choice)
                    break

        # Get list of new views from dictionary. Also, drop views in existing MDIM if needed (e.g. if there are collisions and overwrite_dimension_choice=True)
        new_views_list = []
        for new_views in new_views_all:
            if new_views["overwrite"]:
                # 1) TODO: Get list of dimensions to drop
                dimensions_drop = [v.dimensions for v in new_views["views"]]
                # 2) Drop dimensions
                self.drop_views(dimensions_drop)
            else:
                try:
                    check_duplicate_views(new_views["views"] + self.views)
                except DuplicateChartViews:
                    raise DuplicateChartViews(
                        f"Duplicate views found (dimension `{new_views['dimension']}`, new choice `{new_views['choice_new']}`)! If you want to overwrite the existing views, set `overwrite_dimension_choice=True` in the parameters."
                    )
            # Add views to list
            new_views_list.extend(new_views["views"])

        # Extend views
        self.views.extend(new_views_list)

        # Remove original choices if asked to. Use the choices snapshotted in
        # the loop above — see the long comment on `choices = …` for why.
        for new_views in new_views_all:
            if new_views["replace"]:
                dimension = new_views["dimension"]
                choices = new_views["choices"]
                # Remove views with old choices
                self.views = [view for view in self.views if view.dimensions[dimension] not in choices]
                # Remove unused choices (only for the dimension being replaced, not all dimensions)
                self.prune_dimension_choices(dimension_slugs=[dimension])

        # Drop dimension if it has only one choice in use
        if drop_dimensions_if_single_choice:
            self.prune_dimensions()

    def set_global_config(
        self,
        config: dict[str, Any],
        params: dict[str, Any] | None = None,
    ):
        self.edit_views(
            [
                # General
                {
                    "config": config,
                }
            ],
            params=params,
        )

    def set_global_metadata(
        self,
        metadata: dict[str, Any],
        params: dict[str, Any] | None = None,
    ):
        self.edit_views(
            [
                # General
                {
                    "metadata": metadata,
                }
            ],
            params=params,
        )

    def edit_views(
        self,
        edits: list[dict[str, Any]],
        params: dict[str, Any] | None = None,
    ):
        """Edit the display of a view. Text can come from `config` (Grapher config) or `metadata` (Grapher metadata, i.e. text in the data page).

        Args:
            edits (list[dict[str, Any]]): List of dictionaries with the following keys
                - dimensions: dict[str, str]
                    Slugs of the dimensions to edit. The keys are the dimension slugs, and the values are the new choice slugs.
                - config: dict[str, Any]
                    The config for the new choice. E.g. useful to tweak the chart type.
                - metadata: dict[str, Any]
                    The metadata for the new choice. E.g. useful to tweak the metadata around the chart in a data page (e.g. description key, etc.)
            params (dict[str, Any]): Optional parameters to pass to the config and metadata. Keys of the dictionary are the parameter names, and values can either be strings or callables. NOTE: Callables must have one argument, which should be the grouped view. See Example 2 below for more details.
        """
        # Check edits is a list of dicts
        if not isinstance(edits, list):
            raise TypeError("Edits must be a list of dictionaries!")
        if not all(isinstance(edit, dict) for edit in edits):
            raise TypeError("Edits must be a list of dictionaries!")

        # Create CommonView objects
        common_views = []
        for edit in edits:
            ## Create common view
            cv = CommonView(**edit)
            common_views.append(cv)

        # Apply common views (with priority over view-specific config)
        ## NOTE: we allow to fill in a view with a parametrized config and metadata. We then make sure to fill in the parameters. We do it this way to avoid touching `combine_with_common` method.
        for view in self.views:
            ## Combine with common views
            view.combine_with_common(common_views, common_has_priority=True)
            ## TODO: Fill in possible params
            view = _set_config_metadata_with_params(view, view.config, view.metadata, params)

    def _sanity_check_view_grouping(
        self,
        dimension: str,
        choices: list[str],
        choice_new_slug: str,
    ):
        # Sanity checks
        dimension_choices = self.dimension_choices
        # Check that the dimension exists
        if dimension not in set(dimension_choices):
            raise ValueError(f"Dimension {dimension} not found in dimensions!")

        # Check that the choices exist
        if not all([choice in dimension_choices[dimension] for choice in choices]):
            raise ValueError(
                f"Choices {choices} not found in dimension {dimension}! Available choices are: {dimension_choices[dimension]}"
            )

        # Check that the new choice slug is not IN USE. Note that it could still be in the dimension choices, but not in use. NOTE: this is tricky. As implemented above it fails for war/latest/mars chart step.
        # choices_in_use = self.dimension_choices_in_use()
        # if choice_new_slug in choices_in_use[dimension]:
        #     raise ValueError(
        #         f"Choice slug `{choice_new_slug}` already exists in dimension {dimension}! Available choices are: {dimension_choices[dimension]}"
        #     )

    def create_new_grouped_views(
        self,
        dimension: str,
        choices: list[str],
        choice_new_slug: str,
        view_config: dict[str, Any] | None = None,
        view_metadata: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None,
    ) -> list[View]:
        """Create new grouped views."""
        if params is None:
            params = {}

        if self._group_operations_done > 0:
            log.warning(
                "If you are doing more than one group operation, consider using `group_views` instead. It is optimized for batch operations, where each grouping is done in parallel."
            )
        # Prepare groups of views
        grouped = defaultdict(list)
        for view in self.views:
            # Build a key excluding the dimension we're grouping
            key = tuple((k, v) for k, v in view.dimensions.items() if k != dimension)
            if view.dimensions[dimension] in choices:
                grouped[key].append(view)

        # Combine views
        new_views = []
        new_view_groups = list(grouped.values())
        for view_group in new_view_groups:
            # Sort view_group according to the order in choices list
            # This ensures indicators appear in the same order as specified in choices
            view_group_sorted = sorted(view_group, key=lambda v: choices.index(v.dimensions[dimension]))
            # Create dimensions for new view
            new_dimensions = view_group_sorted[0].dimensions.copy()
            new_dimensions[dimension] = choice_new_slug
            # Create new view
            new_view = View(
                dimensions=new_dimensions,
                indicators=_combine_view_indicators(view_group_sorted),
            )
            # Mark as grouped view
            new_view.mark_as_grouped()

            # Create config for new view
            new_view = _set_config_metadata_with_params(new_view, view_config, view_metadata, params)

            # Add new view to list
            new_views.append(new_view)

        return new_views


def _expand_params(params: dict[str, Any], view: View) -> dict[str, Any]:
    """Expand parameters in the config and metadata."""
    # Create config for new view
    params_view = params.copy()
    for p, k in params_view.items():
        if isinstance(k, Callable):
            params_view[p] = k(view)
    return params_view


def _set_config_metadata_with_params(
    view,
    view_config: dict[str, Any] | GrapherConfig | None = None,
    view_metadata: Any | None = None,
    params: dict[str, Any] | None = None,
) -> View:
    # Set params to dict if None
    if params is None:
        params = {}

    # Sanity check
    if (view_config is None) and (view_metadata is None):
        return view
        # raise ValueError("Either view_config or view_metadata must be provided!")

    # Execute callables in params to get a proper dict[str, str]
    params_view = _expand_params(params, view)

    # Get config and metadata filled with params
    new_config = fill_placeholders(view_config, params_view) if view_config else None
    new_metadata = fill_placeholders(view_metadata, params_view) if view_metadata else None

    # Run callbacks on config and metadata
    new_config = run_callbacks(new_config, view)
    new_metadata = run_callbacks(new_metadata, view)

    # Add config and metadata to new view
    view.config = new_config
    view.metadata = new_metadata

    return view


def _combine_view_indicators(views: list[View]):
    y_indicators = []
    for view in views:
        if view.indicators.has_non_y_indicators():
            raise NotImplementedError(
                "Merging indicators from views is only implemented for views with *only* y indicators."
            )
        if view.indicators.y is None:
            raise ValueError("View must have y indicators to be combined.")
        y_indicators.extend(deepcopy(view.indicators.y))

    indicators = ViewIndicators(y=y_indicators)
    return indicators


def check_duplicate_views(views: list[View]):
    """Check for duplicate views in the chart."""
    seen_dims = set()
    for view in views:
        dims = tuple(view.dimensions.items())
        if dims in seen_dims:
            raise DuplicateChartViews(f"Duplicate view:\n\n{yaml.dump(view.dimensions)}")
        seen_dims.add(dims)


def replace_catalog_paths_with_ids(config):
    """Replace special metadata fields with their corresponding IDs in the database.

    In ETL, we allow certain fields in the config file to reference indicators by their catalog path. However, this is not yet supported in the Grapher API, so we need to replace these fields with the corresponding indicator IDs.

    NOTE: I think this is something that we should discuss changing on the Grapher side. So I see this function as a temporary workaround.

    Currently, affected fields are:

    - views[].config.sortColumnSlug   (string slug)
    - views[].config.map.columnSlug   (string slug)
    - views[].config.colorVariableId  (integer variableId)
    - views[].config.xVariableId      (integer variableId)
    - views[].config.sizeVariableId   (integer variableId)

    Slug fields stay strings; the *VariableId fields are coerced to int so the
    Grapher admin API doesn't reject them. ``map_indicator_path_to_id`` accepts
    either a pure-digit value (passes through) or a catalog path — short
    (``table#col``) or full (``grapher/ns/version/table/file#col``) — and
    resolves the latter via a DB lookup.

    These fields above are treated like fields in `dimensions`, and also accessed from:
    - `expand_catalog_paths`: To expand the indicator URI to be in its complete form.
    - `validate_multidim_config`: To validate that the indicators exist in the database.

    TODO: There might be other fields which might make references to indicators:
        - config.focusedSeriesNames
    """
    VAR_ID_FIELDS = ("colorVariableId", "xVariableId", "sizeVariableId")

    if "views" in config:
        views = config["views"]
        for view in views:
            if "config" not in view:
                continue
            vcfg = view["config"]
            # Slug fields — keep as string
            if "sortColumnSlug" in vcfg:
                vcfg["sortColumnSlug"] = str(map_indicator_path_to_id(vcfg["sortColumnSlug"]))
            if "map" in vcfg and "columnSlug" in vcfg["map"]:
                vcfg["map"]["columnSlug"] = str(map_indicator_path_to_id(vcfg["map"]["columnSlug"]))
            # VariableId fields — coerce to int
            for fname in VAR_ID_FIELDS:
                if fname in vcfg:
                    vcfg[fname] = int(map_indicator_path_to_id(vcfg[fname]))

    return config


_pattern = re.compile(r"_([a-z])")


def snake_to_camel(s: str) -> str:
    # Use the compiled pattern to substitute underscores with the uppercase letter.
    return _pattern.sub(lambda match: match.group(1).upper(), s)


def _flatten_description_key(description_key: list[Any]) -> list[str]:
    """`- *anchor` authoring produces nested lists; flatten them like dataset YAML
    metadata does."""
    return [item for sub in description_key for item in ([sub] if isinstance(sub, str) else sub)]


def _convert_description_key_lists(config: dict[str, Any], context: str | None = None) -> None:
    """Convert description_key lists to markdown strings in the chart-level
    and per-view metadata of a chart config (in place)."""
    metadatas = [config.get("metadata"), *(view.get("metadata") for view in config.get("views", []))]
    for metadata in metadatas:
        if metadata and isinstance(metadata.get("description_key"), list):
            flat = _flatten_description_key(metadata["description_key"])
            # The conversion below joins the items into a markdown string, which hides a
            # corrupted list (e.g. one bullet per character) rather than failing on it.
            validate_description_key_list(flat, context=context)
            metadata["description_key"] = description_key_to_string(flat)


# model.core
def camelize(obj: Any, exclude_keys: set[str] | None = None) -> Any:
    """
    Recursively converts dictionary keys from snake_case to camelCase, unless the key is in exclude_keys.

    Parameters:
        obj: The object (dict, list, or other) to process.
        exclude_keys: An optional iterable of keys that should not be converted (including nested values).
    """
    exclude_keys = exclude_keys or set()

    if isinstance(obj, dict):
        new_obj: dict[Any, Any] = {}
        for key, value in obj.items():
            # Leave the key unchanged if it's in the exclusion list
            if key in exclude_keys:
                new_obj[key] = value
            else:
                new_obj[snake_to_camel(key)] = camelize(value, exclude_keys)
        return new_obj
    elif isinstance(obj, list):
        return [camelize(item, exclude_keys) for item in obj]
    else:
        return obj


def run_callbacks(data, view):
    """Run callbacks on the data."""
    if data is None:
        return data

    if isinstance(data, dict):
        return {k: run_callbacks(v, view) for k, v in data.items()}

    if isinstance(data, (list, tuple, set)):
        container_type = type(data)
        return container_type(run_callbacks(item, view) for item in data)

    if inspect.isfunction(data):
        # All placeholders are present – safe to format
        return data(view)
    # Otherwise, return the data as is
    return data


def sanity_check_grouped_view(view: View) -> None:
    """
    Perform sanity checks on grouped views.

    Validates that grouped views have proper metadata configuration,
    specifically checking for required description fields.

    Args:
        view: The grouped view to validate

    Warns:
        UserWarning: If required metadata fields are missing
    """
    import warnings

    # Check if metadata is defined
    if view.metadata is None:
        warnings.warn(
            f"Grouped view with dimensions {view.dimensions} is missing 'metadata' attribute. "
            "Consider adding metadata with 'description_key' and 'description_short' fields.",
            UserWarning,
            stacklevel=2,
        )
        return

    # Normalise to a dict for easier checking
    metadata_dict = (
        view.metadata
        if isinstance(view.metadata, dict)
        else view.metadata.to_dict()  # ty: ignore[missing-attribute, not-callable]
        if hasattr(view.metadata, "to_dict")
        else {}
    )

    # Check for description_key
    if "description_key" not in metadata_dict or metadata_dict["description_key"] is None:
        warnings.warn(
            f"Grouped view with dimensions {view.dimensions} is missing 'description_key' in metadata. "
            "This field provides key information about the grouped view.",
            UserWarning,
            stacklevel=2,
        )

    # Check for description_short
    if "description_short" not in metadata_dict or metadata_dict["description_short"] is None:
        warnings.warn(
            f"Grouped view with dimensions {view.dimensions} is missing 'description_short' in metadata. "
            "This field provides a short description of the grouped view.",
            UserWarning,
            stacklevel=2,
        )
