# Database queries and data loading
import json
import re
from typing import Any

import pandas as pd
from rich import print as rprint
from structlog import get_logger

from etl import config
from etl.db import read_sql

log = get_logger()


def _multidim_filter_clause(slug_filters: list[str] | None, table_alias: str = "md") -> tuple[str, list[str]]:
    """Build a WHERE clause that matches a multidim by published slug, by short_name
    (the part after ``#`` in catalogPath), or by namespace path segment.

    Why three matchers:
    - ``slug`` exact: already-published mdims keyed by their public URL slug.
    - short_name: drafts have ``slug = NULL`` but always carry a catalogPath with
      a short_name after ``#`` (e.g. ``natural_disasters/latest/affected#affected``),
      so ``-s affected`` should still find them.
    - path segment: lets the user filter by namespace (``-s natural_disasters``)
      and pick up every mdim under it without listing each short_name.

    Returns ``(where_clause, params)``. The clause uses ``%s`` placeholders so
    the caller can pass ``params`` to a parameterized query — this avoids SQL
    injection from CLI input and correctly handles slugs with quotes. LIKE
    wildcards (``%`` and ``_``) inside slugs are escaped so they don't expand
    the match silently.
    """
    if not slug_filters:
        return "", []

    placeholders = ", ".join(["%s"] * len(slug_filters))
    clauses = [
        f"{table_alias}.slug IN ({placeholders})",
        f"SUBSTRING_INDEX({table_alias}.catalogPath, '#', -1) IN ({placeholders})",
    ]
    params: list[str] = list(slug_filters) * 2

    # Escape LIKE wildcards so e.g. an underscore in the slug stays literal.
    def _escape_like(s: str) -> str:
        return s.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")

    for slug in slug_filters:
        escaped = _escape_like(slug)
        clauses.append(f"{table_alias}.catalogPath LIKE %s")
        params.append(f"%/{escaped}/%")
        clauses.append(f"{table_alias}.catalogPath LIKE %s")
        params.append(f"{escaped}/%")

    return f"WHERE ({' OR '.join(clauses)})", params


def fetch_multidim_data(slug_filters: list[str] | None = None) -> pd.DataFrame:
    """Fetch multidimensional indicator data from the database.

    Args:
        slug_filters: Optional list of multidim slugs to filter by. Each filter
            matches against the published slug, the short_name (part after ``#``
            in catalogPath), or any path segment of the catalogPath, so callers
            can target drafts by short_name and whole namespaces by name.

    Returns:
        DataFrame with columns: id, collectionSlug, dimensions, chartConfigId,
                                chart_config, and variable_* columns
    """
    where_clause, where_params = _multidim_filter_clause(slug_filters, table_alias="md")
    # For drafts, ``slug`` is NULL — fall back to the catalogPath's short_name so
    # downstream code (grouping, display) has a stable identifier per collection.
    collection_slug_expr = "COALESCE(md.slug, SUBSTRING_INDEX(md.catalogPath, '#', -1))"

    # Fetch views without configs first
    query = f"""
        SELECT
            mx.id as id,
            'multidim' as view_type,
            {collection_slug_expr} as collectionSlug,
            mx.viewId as dimensions,
            md.published as mdim_published,
            md.catalogPath as mdim_catalog_path,
            mx.chartConfigId,
            cc.config as chart_config,
            v.id as variable_id,
            v.name as variable_name,
            v.unit as variable_unit,
            v.description as variable_description,
            v.shortUnit as variable_short_unit,
            v.shortName as variable_short_name,
            v.display as variable_display,
            v.titlePublic as variable_title_public,
            v.titleVariant as variable_title_variant,
            v.descriptionShort as variable_description_short,
            v.descriptionFromProducer as variable_description_from_producer,
            v.descriptionKey as variable_description_key,
            v.descriptionProcessing as variable_description_processing,
            v.attribution as variable_attribution,
            v.attributionShort as variable_attribution_short
        FROM multi_dim_data_pages md
        JOIN multi_dim_x_chart_configs mx ON md.id = mx.multiDimId
        LEFT JOIN chart_configs cc ON mx.chartConfigId = cc.id
        LEFT JOIN variables v ON mx.variableId = v.id
        {where_clause}
        ORDER BY {collection_slug_expr}, mx.viewId
    """

    log.info("Fetching multidimensional indicator data from database...")
    df = read_sql(query, params=tuple(where_params) if where_params else None)
    log.info(f"Fetched {len(df)} multidim view records")

    # Fetch multidim configs separately (much more efficient). Same filter clause,
    # and same COALESCE so configs join cleanly to drafts on the synthetic slug.
    config_where, config_params = _multidim_filter_clause(slug_filters, table_alias="multi_dim_data_pages")
    config_query = f"""
        SELECT {collection_slug_expr.replace("md.", "multi_dim_data_pages.")} as slug, config
        FROM multi_dim_data_pages
        {config_where}
    """
    log.info("Fetching multidim configs...")
    configs_df = read_sql(config_query, params=tuple(config_params) if config_params else None)
    log.info(f"Fetched {len(configs_df)} multidim config(s)")

    # Deduplicate configs by slug (keep first occurrence)
    configs_df = configs_df.drop_duplicates(subset=["slug"], keep="first")

    # Merge configs with views
    df = df.merge(
        configs_df.rename(columns={"slug": "collectionSlug", "config": "collection_config"}),
        on="collectionSlug",
        how="left",
    )

    return df


def aggregate_multidim_views(df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate multidim views by grouping variables for each view.

    Args:
        df: Raw dataframe from fetch_multidim_data

    Returns:
        Aggregated dataframe with one row per multidim view
    """
    # Build aggregation dict for all variable columns
    var_cols = [c for c in df.columns if c.startswith("variable_")]
    agg_dict = {col: lambda x: list(x.dropna()) for col in var_cols}

    # Group by multidim view and aggregate variable metadata
    # Use dropna=False to preserve rows with NULL collectionSlug
    agg_df = (
        df.groupby(
            [
                "id",
                "view_type",
                "collectionSlug",
                "dimensions",
                "mdim_published",
                "mdim_catalog_path",
                "chartConfigId",
                "chart_config",
                "collection_config",
            ],
            dropna=False,
        )
        .agg(agg_dict)
        .reset_index()
    )

    return agg_df


def fetch_posts(post_slugs: list[str] | None = None) -> list[dict[str, Any]]:
    """Fetch post markdown from posts_gdocs table.

    Posts include articles, data insights, and topic pages.

    Args:
        post_slugs: Optional list of post slugs to filter by

    Returns:
        List of post dictionaries with markdown content
    """
    log.info("Fetching posts from database...")

    # Build WHERE clause for SQL query
    where_clause = ""
    if post_slugs:
        slugs_str = "', '".join(post_slugs)
        where_clause = f"WHERE slug IN ('{slugs_str}')"

    query = f"""
        SELECT
            id,
            slug,
            type,
            'post' as view_type,
            markdown
        FROM posts_gdocs
        {where_clause}
        ORDER BY slug
    """

    df = read_sql(query)
    log.info(f"Fetched {len(df)} post(s)")

    if df.empty:
        return []

    result: list[dict[str, Any]] = df.to_dict("records")  # ty: ignore
    return result


def fetch_chart_configs(chart_slugs: list[str] | None = None) -> list[dict[str, Any]]:
    """Fetch chart configs from database by slug, including variable metadata.

    Args:
        chart_slugs: Optional list of chart slugs to filter by

    Returns:
        List of chart config dictionaries with variable metadata
    """
    log.info("Fetching chart configs from database...")

    # Build WHERE clause for SQL query
    where_clause = ""
    if chart_slugs:
        slugs_str = "', '".join(chart_slugs)
        where_clause = f"WHERE cc.slug IN ('{slugs_str}')"
    else:
        # By default, only get published charts with slugs
        where_clause = "WHERE cc.slug IS NOT NULL"

    # Fetch charts with their variable metadata (similar to multidim views)
    query = f"""
        SELECT
            c.id,
            cc.id as config_id,
            cc.slug,
            'chart' as view_type,
            cc.config as chart_config,
            v.id as variable_id,
            v.name as variable_name,
            v.unit as variable_unit,
            v.description as variable_description,
            v.shortUnit as variable_short_unit,
            v.shortName as variable_short_name,
            v.display as variable_display,
            v.titlePublic as variable_title_public,
            v.titleVariant as variable_title_variant,
            v.descriptionShort as variable_description_short,
            v.descriptionFromProducer as variable_description_from_producer,
            v.descriptionKey as variable_description_key,
            v.descriptionProcessing as variable_description_processing,
            v.attribution as variable_attribution,
            v.attributionShort as variable_attribution_short
        FROM charts c
        JOIN chart_configs cc ON c.configId = cc.id
        LEFT JOIN JSON_TABLE(
            cc.config,
            '$.dimensions[*]' COLUMNS(
                variableId INT PATH '$.variableId'
            )
        ) jt ON TRUE
        LEFT JOIN variables v ON jt.variableId = v.id
        {where_clause}
        ORDER BY cc.slug, c.id
    """

    df = read_sql(query)
    log.info(f"Fetched {len(df)} chart records (charts x variables, which will be aggregated)")

    if df.empty:
        return []

    # Build aggregation dict for all variable columns
    var_cols = [c for c in df.columns if c.startswith("variable_")]
    agg_dict = {col: lambda x: list(x.dropna()) for col in var_cols}

    # Aggregate by chart to group all variables together
    agg_df = (
        df.groupby(["id", "config_id", "slug", "view_type", "chart_config"], dropna=False).agg(agg_dict).reset_index()
    )

    result: list[dict[str, Any]] = agg_df.to_dict("records")  # ty: ignore
    log.info(f"Aggregated to {len(result)} chart configs")
    return result


def extract_chart_fields(chart_config: dict[str, Any]) -> list[tuple[str, Any]]:
    """Extract human-readable fields from chart config JSON.

    Args:
        chart_config: Chart configuration dictionary from chart_configs.config

    Returns:
        List of (field_name, field_value) tuples for all text fields
    """
    fields = []

    # Top-level text fields (excluding internalNotes as requested)
    for field_name in ["title", "subtitle", "note", "sourceDesc"]:
        if field_name in chart_config and chart_config[field_name]:
            fields.append((field_name, chart_config[field_name]))

    # Extract display names and other text from dimensions
    if "dimensions" in chart_config and chart_config["dimensions"]:
        for dim_idx, dimension in enumerate(chart_config["dimensions"]):
            if "display" in dimension and dimension["display"]:
                for display_key, display_value in dimension["display"].items():
                    # Only include string fields (names, labels, tooltips, etc.)
                    if isinstance(display_value, str) and display_value.strip():
                        field_key = f"dimension_{dim_idx}_display_{display_key}"
                        fields.append((field_key, display_value))

    return fields


def extract_human_readable_text(config_json: str) -> str:
    """Extract only human-readable fields from config JSON and strip template variables.

    Args:
        config_json: JSON string of multidim config

    Returns:
        Cleaned text with only human-readable content and templates removed
    """
    try:
        config = json.loads(config_json)
    except json.JSONDecodeError:
        # Fallback to full text if parse fails
        return config_json

    texts = []

    def extract(obj: Any, depth: int = 0) -> None:
        if depth > 10:  # Prevent infinite recursion
            return

        if isinstance(obj, dict):
            for key, value in obj.items():
                # Extract common human-readable field names
                if key in [
                    "title",
                    "title_variant",  # Multidim title variant
                    "subtitle",
                    "note",
                    "description",
                    "label",
                    "text",
                    "tooltip",
                    "name",  # Dimension/choice names
                    "group",  # Choice groups
                    "explorerSubtitle",  # Multidim shown as a data explorer
                    "sourceName",  # Display metadata
                    "sourceDesc",  # Source description (grapher config)
                    "additionalInfo",  # Display metadata
                    "dataPublishedBy",  # Display metadata
                ]:
                    if isinstance(value, str):
                        # Strip {template} patterns like {welfare['welfare_type'][wel]}
                        cleaned = re.sub(r"\{[^}]+\}", "", value)
                        if cleaned.strip():
                            texts.append(cleaned)
                extract(value, depth + 1)
        elif isinstance(obj, list):
            for item in obj:
                extract(item, depth + 1)

    extract(config)
    return "\n".join(texts)


def load_views(
    slug_list: list[str] | None, limit: int | None, content_type: tuple[str, ...] | None = None
) -> list[dict[str, Any]]:
    """Load views from database and aggregate by view ID.

    Args:
        slug_list: List of slugs to filter by (works for multidims, charts, and posts)
        limit: Maximum number of views to return
        content_type: Optional filter by content type(s) ('multidim', 'chart', or 'post').
                     Can be a tuple of multiple types to include.

    Returns:
        List of view dictionaries (multidims, charts, and posts)
    """
    # Fetch data from sources based on content_type filter (or all sources if no filter)
    # When slug_list is provided, all queries filter by the same slugs
    if not content_type or "multidim" in content_type:
        df_mdims = fetch_multidim_data(slug_filters=slug_list)
    else:
        df_mdims = pd.DataFrame()

    if not content_type or "chart" in content_type:
        chart_configs = fetch_chart_configs(chart_slugs=slug_list)
    else:
        chart_configs = []

    if not content_type or "post" in content_type:
        posts = fetch_posts(post_slugs=slug_list)
    else:
        posts = []

    # Check if we got any results
    if df_mdims.empty and not chart_configs and not posts:
        if slug_list:
            slugs_str = ", ".join(slug_list)
            rprint(f"[red]Error: No views found for slug(s) '{slugs_str}'[/red]")
        else:
            rprint("[red]Error: No multidim, chart, or post views found in database[/red]")
        return []

    # Aggregate views
    agg_df = aggregate_multidim_views(df_mdims) if not df_mdims.empty else pd.DataFrame()

    # Sort by collectionSlug to group views from same collection together
    # This ensures batches don't mix different collections, which would confuse Claude
    if not agg_df.empty:
        agg_df = agg_df.sort_values("collectionSlug").reset_index(drop=True)

    views: list[dict[str, Any]] = agg_df.to_dict("records")  # ty: ignore

    # Add chart configs as views (charts are treated as single "views" without collections)
    views.extend(chart_configs)

    # Add posts as views (posts are individual items without collections)
    views.extend(posts)

    # Apply content type filter if specified
    if content_type:
        original_count = len(views)
        views = [v for v in views if v.get("view_type") in content_type]
        if original_count > len(views):
            types_str = ", ".join(content_type)
            rprint(
                f"[yellow]Filtered to {len(views)} view(s) of type(s) [{types_str}] from {original_count} total[/yellow]"
            )

    # Apply limit if specified
    if limit is not None and limit > 0:
        views = views[:limit]
        rprint(f"[yellow]Limiting to first {limit} views (for testing)[/yellow]")

    # Add collection config pseudo-views for AI semantic checking
    # These will be checked alongside regular views
    configs_by_slug = {}
    for view in views:
        slug = view.get("collectionSlug")
        config = view.get("collection_config")
        view_type = view.get("view_type", "multidim")
        if slug and config and slug not in configs_by_slug:
            # Create a pseudo-view for this collection's config
            config_view = {
                "id": f"config_{slug}",
                "view_type": view_type,
                "collectionSlug": slug,
                "config_text": extract_human_readable_text(config),
                "is_config_view": True,
                # Copy multidim-specific fields for URL building
                "mdim_published": view.get("mdim_published", True),
                "mdim_catalog_path": view.get("mdim_catalog_path"),
                # Add empty lists for expected fields
                "variable_name": [],
                "variable_description": [],
                "variable_title_public": [],
                "variable_description_short": [],
                "variable_description_from_producer": [],
                "variable_description_key": [],
                "variable_description_processing": [],
            }
            configs_by_slug[slug] = config_view
            views.append(config_view)

    if slug_list:
        slugs_str = ", ".join(slug_list)
        rprint(f"[cyan]Filtering to slug(s): {slugs_str}[/cyan]")

    config_count = len(configs_by_slug)

    # Count charts and posts separately (they have view_type="chart" and "post")
    chart_count = len([v for v in views if v.get("view_type") == "chart"])
    post_count = len([v for v in views if v.get("view_type") == "post"])

    breakdown = f"{len(agg_df)} multidim views + {config_count} configs"
    if chart_count > 0:
        breakdown += f" + {chart_count} charts"
    if post_count > 0:
        breakdown += f" + {post_count} posts"

    rprint(f"[cyan]Aggregated to {len(views)} unique objects to inspect ({breakdown})...[/cyan]\n")

    return views


def parse_multidim_view_id(view_id: str, mdim_config: str | None) -> dict[str, str]:
    """Parse multidim viewId into dimension values.

    ViewId format: choice values are ordered alphabetically by dimension slug.
    E.g., for dimensions [metric, antigen], viewId "comparison__vaccinated" maps to
    {antigen: comparison, metric: vaccinated} (alphabetical order: antigen, metric).

    Args:
        view_id: ViewId string like "level_side_by_side__number__both"
        mdim_config: JSON config string with dimension definitions

    Returns:
        Dict mapping dimension slugs to choice slugs
    """
    if not view_id or not mdim_config:
        return {}

    try:
        config = json.loads(mdim_config)
        dimensions = config.get("dimensions", [])

        if not dimensions:
            return {}

        # Split viewId by double underscore to get choice values
        parts = view_id.split("__")

        if len(parts) != len(dimensions):
            return {}

        # Sort dimension slugs alphabetically (this is the viewId ordering convention)
        dim_slugs_sorted = sorted([dim.get("slug", "") for dim in dimensions])

        # Map sorted dimension slugs to viewId parts
        result = {}
        for dim_slug, choice_slug in zip(dim_slugs_sorted, parts):
            if dim_slug:
                result[dim_slug] = choice_slug

        return result
    except (json.JSONDecodeError, AttributeError, KeyError):
        return {}


def parse_chart_config(chart_config_raw: Any) -> dict[str, Any]:
    """Parse chart_config field which can be a dict (chart views) or JSON string (multidim views).

    Args:
        chart_config_raw: Raw chart_config value - can be dict or JSON string

    Returns:
        Parsed chart config dict, or empty dict if not present
    """
    if isinstance(chart_config_raw, dict):
        return chart_config_raw
    elif chart_config_raw:
        try:
            return json.loads(chart_config_raw)
        except (json.JSONDecodeError, TypeError):
            return {}
    return {}


def parse_dimensions(dimensions_raw: Any, mdim_config: str | None = None) -> dict[str, Any]:
    """Parse dimensions field which can be a dict, JSON or a multidim viewId.

    Args:
        dimensions_raw: Raw dimensions value from database
        mdim_config: For multidims, the JSON config string

    Returns:
        Parsed dimensions dict, or empty dict if not applicable
    """
    if not dimensions_raw:
        return {}
    if isinstance(dimensions_raw, dict):
        # Already parsed
        return dimensions_raw
    if isinstance(dimensions_raw, str) and dimensions_raw.startswith("{"):
        return json.loads(dimensions_raw)
    # Mdim: dimensions is a viewId - parse it with the config
    return parse_multidim_view_id(str(dimensions_raw), mdim_config)


def build_multidim_url(
    slug: str,
    dimensions: dict[str, Any],
    mdim_published: bool = True,
    mdim_catalog_path: str | None = None,
) -> str:
    """Build URL for a multidim view with dimensions.

    Args:
        slug: Multidim slug (e.g., 'air-pollution')
        dimensions: Dictionary of dimension key-value pairs
        mdim_published: Whether the multidim is published
        mdim_catalog_path: Catalog path for unpublished multidims

    Returns:
        Full URL to the view with properly encoded query parameters
    """
    from urllib.parse import quote, urlencode

    base_url = config.OWID_ENV.site

    params = {k: v for k, v in dimensions.items() if v}
    query = f"?{urlencode(params)}" if params else ""

    if mdim_published:
        # Published multidim: /grapher/{slug}?dimensions
        return f"{base_url}/grapher/{slug}{query}"

    # Unpublished multidim: /admin/grapher/{catalogPath}?dimensions#{slug}
    # Ensure catalog_path is a string before quoting
    catalog_path = quote(str(mdim_catalog_path) if mdim_catalog_path is not None else "", safe="")
    return f"{base_url}/admin/grapher/{catalog_path}{query}#{slug}"
