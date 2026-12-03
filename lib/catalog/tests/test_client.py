#
#  Tests for owid.catalog.api module
#
import pytest

from owid.catalog import Client, Table, fetch, search
from owid.catalog.api import (
    ChartNotFoundError,
    ChartResult,
    IndicatorResult,
    LicenseError,
    ResponseSet,
    TableResult,
)
from owid.catalog.api.charts import parse_chart_slug
from owid.catalog.api.search import PageSearchResult
from owid.catalog.core.charts import ChartTable, ChartTableMeta


class TestClient:
    """Test the unified Client class."""

    def test_client_has_all_apis(self):
        client = Client()
        assert hasattr(client, "charts")
        assert hasattr(client, "_site_search")
        assert hasattr(client, "indicators")
        assert hasattr(client, "tables")

    def test_client_repr(self):
        client = Client()
        assert "Client" in repr(client)


class TestChartsAPI:
    """Test the Charts API."""

    @pytest.mark.integration
    def test_fetch_chart(self):
        """Test fetching chart returns ChartTable directly."""
        client = Client()
        tb = client.charts.fetch("life-expectancy")

        assert isinstance(tb, ChartTable)
        # Table has data (load_data=True by default)
        assert len(tb) > 0
        # Chart slug stored in metadata.short_name
        assert tb.metadata.short_name == "life-expectancy"

    @pytest.mark.integration
    def test_fetch_chart_by_url(self):
        """Test fetching chart by URL returns ChartTable."""
        client = Client()
        tb = client.charts.fetch("https://ourworldindata.org/grapher/life-expectancy")

        assert isinstance(tb, ChartTable)
        assert tb.metadata.short_name == "life-expectancy"

    @pytest.mark.integration
    def test_load_chart_table_data(self):
        """Test that fetched chart Table has expected index and columns."""
        client = Client()
        tb = client.charts.fetch("life-expectancy")

        assert len(tb) > 0
        # entities and years are now index columns
        assert "entities" in tb.index.names
        assert "years" in tb.index.names or "dates" in tb.index.names

    @pytest.mark.integration
    def test_load_chart_table_metadata_and_config(self):
        """Test that table metadata, column metadata and chart config are accessible."""
        client = Client()
        tb = client.charts.fetch("life-expectancy")

        # Table metadata should be ChartTableMeta
        assert tb.metadata is not None
        assert isinstance(tb.metadata, ChartTableMeta)
        assert tb.metadata.short_name == "life-expectancy"
        assert tb.metadata.title is not None
        # ChartTableMeta.uri returns chart URL
        assert tb.metadata.uri == "https://ourworldindata.org/grapher/life-expectancy"
        # ChartTableMeta.dataset returns None (charts don't have datasets)
        assert tb.metadata.dataset is None

        # Column metadata should be populated (columns are data columns only, index has entities/years)
        assert len(tb.columns) > 0
        col = tb.columns[0]
        assert tb[col].metadata.unit is not None

        # Origin with citation should be populated
        assert len(tb[col].metadata.origins) > 0
        origin = tb[col].metadata.origins[0]
        assert origin.citation_full is not None

        # Chart config should be accessible via .metadata.chart_config
        assert tb.metadata.chart_config is not None
        assert isinstance(tb.metadata.chart_config, dict)
        assert "title" in tb.metadata.chart_config

    @pytest.mark.integration
    def test_chart_not_found(self):
        client = Client()
        with pytest.raises(ChartNotFoundError):
            client.charts.fetch("this-chart-does-not-exist")

    @pytest.mark.integration
    def test_non_redistributable_chart(self):
        """Test that non-redistributable charts raise LicenseError."""
        client = Client()
        with pytest.raises(LicenseError):
            # LicenseError is raised immediately since load_data=True by default
            client.charts.fetch("test-scores-ai-capabilities-relative-human-performance")

    def test_invalid_url(self):
        client = Client()
        with pytest.raises(ValueError):
            client.charts.fetch("https://example.com/not-a-grapher-url")


class TestChartsAPISearch:
    """Test the Charts API search functionality."""

    @pytest.mark.integration
    def test_charts_search(self):
        """Test searching for charts via ChartsAPI."""
        client = Client()
        results = client.charts.search("life expectancy")

        assert isinstance(results, ResponseSet)
        assert len(results) > 0
        assert all(isinstance(r, ChartResult) for r in results)
        assert results[0].slug
        assert results[0].title

    @pytest.mark.integration
    def test_charts_search_with_countries(self):
        """Test searching with country filters."""
        client = Client()
        results = client.charts.search("gdp", countries=["France"])

        assert isinstance(results, ResponseSet)
        # Results should be filtered by country

    @pytest.mark.integration
    def test_search_results_to_frame(self):
        """Test converting search results to DataFrame."""
        client = Client()
        results = client.charts.search("population")

        df = results.to_frame()
        assert "url" in df.columns
        assert "title" in df.columns
        assert len(df) == len(results)


class TestSiteSearchAPI:
    """Test the internal SiteSearchAPI (advanced usage)."""

    @pytest.mark.integration
    def test_site_search_pages(self):
        """Test searching for pages via _site_search."""
        client = Client()
        results = client._site_search.pages("climate change")

        assert isinstance(results, ResponseSet)
        assert len(results) > 0
        assert all(isinstance(r, PageSearchResult) for r in results)
        assert results[0].slug
        assert results[0].title

    @pytest.mark.integration
    def test_site_search_charts(self):
        """Test accessing charts via _site_search (should work but not recommended)."""
        client = Client()
        results = client._site_search.charts("gdp")

        assert isinstance(results, ResponseSet)
        assert len(results) > 0

    @pytest.mark.integration
    def test_site_search_charts_limit_warning(self):
        """Test that warning is raised when limit > 100 for charts."""
        import warnings

        client = Client()
        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            results = client._site_search.charts("gdp", limit=150)

            # Check warning was raised
            assert len(w) == 1
            assert issubclass(w[0].category, UserWarning)
            assert "Max allowed of result items is 100" in str(w[0].message)

            # Check that limit was clamped to 100
            assert isinstance(results, ResponseSet)

    @pytest.mark.integration
    def test_site_search_pages_limit_warning(self):
        """Test that warning is raised when limit > 100 for pages."""
        import warnings

        client = Client()
        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            results = client._site_search.pages("climate", limit=200)

            # Check warning was raised
            assert len(w) == 1
            assert issubclass(w[0].category, UserWarning)
            assert "Max allowed of result items is 100" in str(w[0].message)

            # Check that limit was clamped to 100
            assert isinstance(results, ResponseSet)


class TestIndicatorsAPI:
    """Test the Indicators API."""

    @pytest.mark.integration
    def test_search_indicators(self):
        client = Client()
        results = client.indicators.search("solar power generation")

        assert isinstance(results, ResponseSet)
        assert len(results) > 0
        assert all(isinstance(r, IndicatorResult) for r in results)

        # Check result fields
        first = results[0]
        assert first.indicator_id is not None and first.indicator_id > 0
        assert first.title
        assert 0 <= first.score <= 1
        assert first.path

    @pytest.mark.integration
    def test_fetch_indicator(self):
        """Test fetching a specific indicator by path returns Table directly."""
        client = Client()
        # First search to find an indicator path
        results = client.indicators.search("solar power")
        if len(results) > 0:
            # Fetch by path - returns Table with single column
            assert results[0].path
            tb = client.indicators.fetch(results[0].path)
            assert isinstance(tb, Table)
            # Table has data (since load_data=True by default)
            assert len(tb) > 0
            # Should have exactly one column (the indicator)
            assert len(tb.columns) == 1
            # Metadata is accessible on the column
            col_name = tb.columns[0]
            assert tb[col_name].metadata is not None

    def test_fetch_indicator_invalid_format(self):
        """Test that invalid path format raises error."""
        client = Client()
        with pytest.raises(ValueError, match="Invalid indicator path format"):
            # Missing # separator
            client.indicators.fetch("grapher/un/2024/pop/population")

    @pytest.mark.integration
    def test_fetch_indicator_missing_column(self):
        """Test that fetching non-existent column raises error."""
        client = Client()
        # Search to get a valid table path
        results = client.indicators.search("solar power")
        if len(results) > 0:
            # Get table path from path
            assert results[0].path
            table_path = results[0].path.partition("#")[0]
            # Try to fetch with a non-existent column
            with pytest.raises(ValueError, match="Column 'nonexistent_column_12345' not found"):
                client.indicators.fetch(f"{table_path}#nonexistent_column_12345")


class TestTablesAPI:
    """Test the Tables API."""

    @pytest.mark.integration
    def test_search_tables(self):
        client = Client()
        results = client.tables.search(table="population")

        assert isinstance(results, ResponseSet)
        assert len(results) > 0
        assert all(isinstance(r, TableResult) for r in results)

    @pytest.mark.integration
    def test_search_tables_by_namespace(self):
        client = Client()
        results = client.tables.search(table="population", namespace="un")

        assert isinstance(results, ResponseSet)
        assert len(results) > 0
        assert all(r.namespace == "un" for r in results)

    @pytest.mark.integration
    def test_fetch_table(self):
        """Test fetching table by path returns Table directly."""
        client = Client()
        # First search to find a path
        results = client.tables.search(table="population", namespace="un")
        if len(results) > 0:
            path = results[0].path
            # Fetch table directly by path
            tb = client.tables.fetch(path)
            assert isinstance(tb, Table)
            # Table has data (since load_data=True by default)
            assert len(tb) > 0
            # Metadata is accessible
            assert tb.metadata is not None

    def test_fetch_invalid_path(self):
        """Test that fetching with invalid path format raises error."""
        client = Client()
        with pytest.raises(ValueError, match="Invalid catalog path"):
            client.tables.fetch("invalid/path")

    def test_fetch_nonexistent_table(self):
        """Test that fetching non-existent table raises error."""
        client = Client()
        with pytest.raises(KeyError, match="No matching table found"):
            client.tables.fetch("garden/fake/2024-01-01/fake/fake")

    @pytest.mark.integration
    def test_search_with_refresh_index(self):
        """Test that refresh_index parameter forces index re-download."""
        client = Client()

        # First search caches the index
        results1 = client.tables.search(table="population")
        assert len(results1) > 0

        # Search with refresh_index=True should work (forces re-download)
        results2 = client.tables.search(table="population", refresh_index=True)
        assert len(results2) > 0

        # Results should be equivalent
        assert len(results1) == len(results2)


class TestResponseSet:
    """Test the ResponseSet container."""

    def test_iteration(self):
        results = ResponseSet(items=[1, 2, 3], query="test", base_url="https://example.com")

        items = list(results)
        assert items == [1, 2, 3]

    def test_indexing(self):
        results = ResponseSet(items=["a", "b", "c"], query="test", base_url="https://example.com")

        assert results[0] == "a"
        assert results[1] == "b"
        assert results[2] == "c"

    def test_len(self):
        results = ResponseSet(items=[1, 2, 3, 4, 5], query="test", base_url="https://example.com")
        assert len(results) == 5

    def test_total_count_auto_set(self):
        results = ResponseSet(items=[1, 2, 3], query="test", base_url="https://example.com")
        assert results.total_count == 3

    def test_total_count_explicit(self):
        results = ResponseSet(items=[1, 2, 3], query="test", total_count=100, base_url="https://example.com")
        assert results.total_count == 100

    def test_filter(self):
        """Test filtering results with a predicate."""
        # Create mock result objects with version attribute
        from pydantic import BaseModel

        class MockResult(BaseModel):
            version: str
            name: str

        items = [
            MockResult(version="2024-01-01", name="a"),
            MockResult(version="2024-06-01", name="b"),
            MockResult(version="2023-12-01", name="c"),
            MockResult(version="2024-03-01", name="d"),
        ]
        results = ResponseSet(items=items, query="test", base_url="https://example.com")

        # Filter by version (>= "2024-03-01" matches 2024-03-01 and 2024-06-01)
        filtered = results.filter(lambda r: r.version >= "2024-03-01")
        assert len(filtered) == 2
        assert all(r.version >= "2024-03-01" for r in filtered)
        assert {r.name for r in filtered} == {"b", "d"}

        # Filter by name
        filtered = results.filter(lambda r: r.name in ["a", "c"])
        assert len(filtered) == 2
        assert {r.name for r in filtered} == {"a", "c"}

        # Chain filters
        filtered = results.filter(lambda r: r.version >= "2024-01-01").filter(lambda r: r.name != "d")
        assert len(filtered) == 2

    def test_sort_by_string(self):
        """Test sorting by attribute name."""
        from pydantic import BaseModel

        class MockResult(BaseModel):
            version: str
            score: float

        items = [
            MockResult(version="2024-03-01", score=0.8),
            MockResult(version="2024-01-01", score=0.9),
            MockResult(version="2024-06-01", score=0.7),
        ]
        results = ResponseSet(items=items, query="test", base_url="https://example.com")

        # Sort by version ascending
        sorted_results = results.sort_by("version")
        versions = [r.version for r in sorted_results]
        assert versions == ["2024-01-01", "2024-03-01", "2024-06-01"]

        # Sort by version descending
        sorted_results = results.sort_by("version", reverse=True)
        versions = [r.version for r in sorted_results]
        assert versions == ["2024-06-01", "2024-03-01", "2024-01-01"]

        # Sort by score
        sorted_results = results.sort_by("score", reverse=True)
        scores = [r.score for r in sorted_results]
        assert scores == [0.9, 0.8, 0.7]

    def test_sort_by_function(self):
        """Test sorting by key function."""
        from pydantic import BaseModel

        class MockResult(BaseModel):
            name: str
            value: int

        items = [
            MockResult(name="c", value=3),
            MockResult(name="a", value=1),
            MockResult(name="b", value=2),
        ]
        results = ResponseSet(items=items, query="test", base_url="https://example.com")

        # Sort by value using lambda
        sorted_results = results.sort_by(lambda r: r.value)
        values = [r.value for r in sorted_results]
        assert values == [1, 2, 3]

        # Sort by name using lambda
        sorted_results = results.sort_by(lambda r: r.name)
        names = [r.name for r in sorted_results]
        assert names == ["a", "b", "c"]

    def test_latest(self):
        """Test getting the latest result."""
        from pydantic import BaseModel

        class MockResult(BaseModel):
            version: str
            published_at: str
            score: float

        items = [
            MockResult(version="2024-01-01", published_at="2024-01-15", score=0.8),
            MockResult(version="2024-06-01", published_at="2024-06-15", score=0.9),
            MockResult(version="2024-03-01", published_at="2024-03-15", score=0.7),
        ]
        results = ResponseSet(items=items, query="test", base_url="https://example.com")

        # Get latest by version
        latest = results.latest(by="version")
        assert latest.version == "2024-06-01"

        # Get latest by published_at
        latest = results.latest(by="published_at")
        assert latest.published_at == "2024-06-15"

        # Get latest by score
        latest = results.latest(by="score")
        assert latest.score == 0.9

    def test_latest_empty_results(self):
        """Test that latest() raises ValueError on empty results."""
        results = ResponseSet(items=[], query="test", base_url="https://example.com")

        with pytest.raises(ValueError, match="No results available"):
            results.latest(by="version")

    def test_chaining(self):
        """Test chaining multiple convenience methods."""
        from pydantic import BaseModel

        class MockResult(BaseModel):
            version: str
            namespace: str
            score: float

        items = [
            MockResult(version="2024-01-01", namespace="un", score=0.8),
            MockResult(version="2024-06-01", namespace="worldbank", score=0.9),
            MockResult(version="2024-03-01", namespace="un", score=0.7),
            MockResult(version="2024-02-01", namespace="worldbank", score=0.6),
        ]
        results = ResponseSet(items=items, query="test", base_url="https://example.com")

        # Chain filter -> sort -> index
        filtered = results.filter(lambda r: r.namespace == "un").sort_by("version", reverse=True)[0]
        assert filtered.version == "2024-03-01"
        assert filtered.namespace == "un"

        # Chain filter -> sort -> latest
        top = results.filter(lambda r: r.score > 0.6).sort_by("score", reverse=True).latest(by="score")
        assert top.score == 0.9


class TestNormalizeVersion:
    """Test _normalize_version helper."""

    def test_date_passthrough(self):
        from owid.catalog.api.tables import _normalize_version

        assert _normalize_version("2024-01-15") == "2024-01-15"

    def test_year_normalization(self):
        from owid.catalog.api.tables import _normalize_version

        assert _normalize_version("2024") == "2024-99-99"

    def test_latest_sorts_highest(self):
        from owid.catalog.api.tables import _normalize_version

        assert _normalize_version("latest") == "9999-99-99"

    def test_mixed_format_comparison(self):
        from owid.catalog.api.tables import _normalize_version

        versions = ["2024-01-01", "2024", "latest", "2023-12-31"]
        sorted_versions = sorted(versions, key=_normalize_version)
        assert sorted_versions == ["2023-12-31", "2024-01-01", "2024", "latest"]


class TestKeepLatestVersions:
    """Test _keep_latest_versions helper."""

    def test_basic_grouping(self):
        from pydantic import BaseModel

        from owid.catalog.api.tables import _keep_latest_versions

        class Item(BaseModel):
            name: str
            version: str

        items = [
            Item(name="a", version="2023-01-01"),
            Item(name="a", version="2024-06-01"),
            Item(name="b", version="2024-01-01"),
            Item(name="a", version="2024-01-01"),
        ]
        result = _keep_latest_versions(items, key=lambda r: (r.name,))
        assert len(result) == 2
        names = {r.name for r in result}
        assert names == {"a", "b"}
        # The "a" kept should be the 2024-06-01 version
        a_item = next(r for r in result if r.name == "a")
        assert a_item.version == "2024-06-01"

    def test_preserves_order(self):
        from pydantic import BaseModel

        from owid.catalog.api.tables import _keep_latest_versions

        class Item(BaseModel):
            name: str
            version: str

        items = [
            Item(name="b", version="2024-01-01"),
            Item(name="a", version="2024-06-01"),
        ]
        result = _keep_latest_versions(items, key=lambda r: (r.name,))
        assert [r.name for r in result] == ["b", "a"]

    def test_none_version_dropped(self):
        from pydantic import BaseModel

        from owid.catalog.api.tables import _keep_latest_versions

        class Item(BaseModel):
            name: str
            version: str | None

        items = [
            Item(name="a", version=None),
            Item(name="b", version="2024-01-01"),
        ]
        result = _keep_latest_versions(items, key=lambda r: (r.name,))
        assert len(result) == 1
        assert result[0].name == "b"

    def test_empty_input(self):
        from owid.catalog.api.tables import _keep_latest_versions

        assert _keep_latest_versions([], key=lambda r: (r,)) == []

    def test_single_group(self):
        from pydantic import BaseModel

        from owid.catalog.api.tables import _keep_latest_versions

        class Item(BaseModel):
            name: str
            version: str

        items = [
            Item(name="a", version="2023-01-01"),
            Item(name="a", version="2024-01-01"),
            Item(name="a", version="2023-06-01"),
        ]
        result = _keep_latest_versions(items, key=lambda r: (r.name,))
        assert len(result) == 1
        assert result[0].version == "2024-01-01"

    def test_year_vs_date_comparison(self):
        """Test that year-only version sorts after all dates in that year."""
        from pydantic import BaseModel

        from owid.catalog.api.tables import _keep_latest_versions

        class Item(BaseModel):
            name: str
            version: str

        items = [
            Item(name="a", version="2024-12-31"),
            Item(name="a", version="2024"),
        ]
        result = _keep_latest_versions(items, key=lambda r: (r.name,))
        assert len(result) == 1
        assert result[0].version == "2024"  # "2024" normalizes to "2024-99-99" > "2024-12-31"


class TestTablesAPILatest:
    """Integration test for TablesAPI.search with latest=True."""

    @pytest.mark.integration
    def test_latest_deduplicates(self):
        """Search for population with latest=True should have fewer results."""
        client = Client()
        all_results = client.tables.search(table="population")
        latest_results = client.tables.search(table="population", latest=True)

        assert len(latest_results) > 0
        assert len(latest_results) <= len(all_results)

        # Each (namespace, dataset, table, channel) should appear at most once
        seen = set()
        for r in latest_results:
            group = (r.namespace, r.dataset, r.table, r.channel)
            assert group not in seen, f"Duplicate group found: {group}"
            seen.add(group)


class TestDataclassModels:
    """Test the dataclass model objects."""

    def test_chart_result(self):
        result = ChartResult(
            slug="test-chart",
            title="Test Chart",
            site_url="https://ourworldindata.org",
        )

        assert result.slug == "test-chart"
        assert result.title == "Test Chart"
        assert result.site_url == "https://ourworldindata.org"
        assert result.chart_base_url == "https://ourworldindata.org/grapher"
        assert result.url == "https://ourworldindata.org/grapher/test-chart"
        assert result.type == "chart"

    def test_chart_result_explorer_url(self):
        result = ChartResult(
            slug="poverty-explorer",
            title="Poverty Data Explorer",
            type="explorerView",
            query_params="?Indicator=Share+in+poverty",
            site_url="https://ourworldindata.org",
        )

        assert result.url == "https://ourworldindata.org/explorers/poverty-explorer?Indicator=Share+in+poverty"
        assert result.chart_base_url == "https://ourworldindata.org/explorers"

    def test_indicator_result(self):
        result = IndicatorResult(
            indicator_id=123,
            title="Test Indicator",
            score=0.95,
            path="grapher/test/2024/dataset/table#column",
            catalog_url="https://catalog.ourworldindata.org/",
        )

        assert result.indicator_id == 123
        assert result.score == 0.95
        assert result.catalog_url == "https://catalog.ourworldindata.org/"

    def test_table_result(self):
        result = TableResult(
            table="population",
            dataset="un_wpp",
            version="2024-07-11",
            namespace="un",
            channel="garden",
            path="garden/un/2024-07-11/un_wpp/population",
            title="World Population Prospects",
            description="UN World Population Prospects data",
            catalog_url="https://catalog.ourworldindata.org/",
        )

        assert result.table == "population"
        assert result.namespace == "un"
        assert result.title == "World Population Prospects"
        assert result.description == "UN World Population Prospects data"
        assert result.catalog_url == "https://catalog.ourworldindata.org/"

    def test_table_result_optional_fields(self):
        """Test that title and description are optional and default to None."""
        result = TableResult(
            table="population",
            dataset="un_wpp",
            version="2024-07-11",
            namespace="un",
            channel="garden",
            path="garden/un/2024-07-11/un_wpp/population",
            catalog_url="https://catalog.ourworldindata.org/",
        )

        assert result.title is None
        assert result.description is None


class TestParseChartSlug:
    """Test parse_chart_slug with grapher/explorer URLs and plain slugs."""

    def test_plain_slug(self):
        parsed = parse_chart_slug("life-expectancy")
        assert parsed.slug == "life-expectancy"
        assert parsed.query_params == ""
        assert parsed.type == "chart"

    def test_grapher_url(self):
        parsed = parse_chart_slug("https://ourworldindata.org/grapher/life-expectancy")
        assert parsed.slug == "life-expectancy"
        assert parsed.query_params == ""
        assert parsed.type == "chart"

    def test_grapher_url_with_params(self):
        parsed = parse_chart_slug("https://ourworldindata.org/grapher/life-expectancy?tab=table&time=2020")
        assert parsed.slug == "life-expectancy"
        assert parsed.query_params == "?tab=table&time=2020"
        assert parsed.type == "chart"

    def test_explorer_url(self):
        parsed = parse_chart_slug("https://ourworldindata.org/explorers/poverty-explorer")
        assert parsed.slug == "poverty-explorer"
        assert parsed.query_params == ""
        assert parsed.type == "explorerView"

    def test_explorer_url_with_params(self):
        parsed = parse_chart_slug(
            "https://ourworldindata.org/explorers/poverty-explorer?Indicator=Share+in+poverty&Poverty+line=%243+per+day"
        )
        assert parsed.slug == "poverty-explorer"
        assert parsed.query_params == "?Indicator=Share+in+poverty&Poverty+line=%243+per+day"
        assert parsed.type == "explorerView"

    def test_slug_with_query_params(self):
        parsed = parse_chart_slug("education-spending?level=primary&spending_type=gdp_share")
        assert parsed.slug == "education-spending"
        assert parsed.query_params == "?level=primary&spending_type=gdp_share"
        assert parsed.type == "chart"

    def test_invalid_url_raises(self):
        with pytest.raises(ValueError, match="grapher or explorer URL"):
            parse_chart_slug("https://example.com/some-chart")


class TestPopularityAPI:
    """Test the PopularityAPI that ranks search results."""

    URL = "https://example.com/analytics_popularity.parquet"

    @pytest.fixture
    def parquet_server(self, monkeypatch):
        """Serve a small popularity file and count the downloads."""
        import io

        import pandas as pd
        import requests

        from owid.catalog.api import popularity

        monkeypatch.setattr(popularity, "_scores", {})
        buf = io.BytesIO()
        pd.DataFrame(
            {
                "type": ["indicator", "dataset", "chart", "article"],
                "slug": ["grapher/a/2024/b/b#c", "a/2024/b", "https://ourworldindata.org/grapher/x", "some-article"],
                "popularity": [0.5, 0.25, 1.0, 0.75],
            }
        ).to_parquet(buf)
        calls = []

        def get(url, timeout):
            calls.append(url)
            resp = requests.Response()
            resp.status_code = 200
            resp._content = buf.getvalue()
            return resp

        monkeypatch.setattr(popularity.session, "get", get)
        return calls

    def test_client_has_popularity(self):
        from owid.catalog.api.popularity import PopularityAPI

        assert isinstance(Client()._popularity, PopularityAPI)

    def test_fetch_popularity(self, parquet_server):
        from owid.catalog.api.popularity import PopularityAPI

        api = PopularityAPI(url=self.URL)
        assert api.fetch_popularity(["grapher/a/2024/b/b#c", "missing"], "indicator") == {"grapher/a/2024/b/b#c": 0.5}
        assert api.fetch_popularity(["a/2024/b"], "dataset") == {"a/2024/b": 0.25}
        assert api.fetch_popularity(["https://ourworldindata.org/grapher/x"], "chart") == {
            "https://ourworldindata.org/grapher/x": 1.0
        }
        # A slug only scores for its own type
        assert api.fetch_popularity(["a/2024/b"], "indicator") == {}
        assert api.scores("dataset") == {"a/2024/b": 0.25}

    def test_scores_returns_a_copy(self, parquet_server):
        from owid.catalog.api.popularity import PopularityAPI

        api = PopularityAPI(url=self.URL)
        api.scores("dataset").clear()
        assert api.fetch_popularity(["a/2024/b"], "dataset") == {"a/2024/b": 0.25}

    def test_downloads_once_per_process(self, parquet_server):
        from owid.catalog.api.popularity import PopularityAPI

        PopularityAPI(url=self.URL).fetch_popularity(["a/2024/b"], "dataset")
        PopularityAPI(url=self.URL).fetch_popularity(["a/2024/b"], "dataset")
        assert parquet_server == [self.URL]

    def test_empty_slugs_skip_download(self, parquet_server):
        from owid.catalog.api.popularity import PopularityAPI

        assert PopularityAPI(url=self.URL).fetch_popularity([], "indicator") == {}
        assert parquet_server == []

    def test_invalid_type_raises(self):
        from owid.catalog.api.popularity import PopularityAPI

        with pytest.raises(ValueError, match="Invalid type"):
            PopularityAPI().fetch_popularity(["x"], "article")  # ty: ignore[invalid-argument-type]
        with pytest.raises(ValueError, match="Invalid type"):
            PopularityAPI().scores("article")  # ty: ignore[invalid-argument-type]

    @pytest.mark.parametrize("failure", ["http", "not-parquet"])
    def test_failed_download_warns_and_retries(self, monkeypatch, failure):
        import requests

        from owid.catalog.api import popularity

        monkeypatch.setattr(popularity, "_scores", {})

        def get(url, timeout):
            resp = requests.Response()
            resp.status_code = 530 if failure == "http" else 200
            resp._content = b"<html>error</html>"
            resp.url = url
            return resp

        monkeypatch.setattr(popularity.session, "get", get)
        api = popularity.PopularityAPI(url=self.URL)
        with pytest.warns(UserWarning, match="not ranked by popularity"):
            assert api.fetch_popularity(["a/2024/b"], "dataset") == {}
        # A failure isn't cached, so the next search tries again
        assert popularity._scores == {}

    @pytest.mark.integration
    def test_published_file(self):
        """The published file has scores for all three types."""
        from owid.catalog.api import popularity

        api = popularity.PopularityAPI()
        for type in ("indicator", "dataset", "chart"):
            scores = api.scores(type)
            assert len(scores) > 100
            assert all(0.0 <= v <= 1.0 for v in scores.values())


class TestQuickSearch:
    """Test the search() convenience function from quick.py."""

    @pytest.mark.integration
    def test_search_charts_default(self):
        """search() with a query returns ResponseSet[ChartResult] by default."""
        results = search("population")
        assert isinstance(results, ResponseSet)
        assert len(results) > 0
        assert all(isinstance(r, ChartResult) for r in results)

    @pytest.mark.integration
    def test_search_tables(self):
        """search(kind='table') returns ResponseSet[TableResult]."""
        results = search("population", kind="table")
        assert isinstance(results, ResponseSet)
        assert len(results) > 0
        assert all(isinstance(r, TableResult) for r in results)

    @pytest.mark.integration
    def test_search_indicators(self):
        """search(kind='indicator') returns ResponseSet[IndicatorResult]."""
        results = search("life expectancy", kind="indicator")
        assert isinstance(results, ResponseSet)
        assert len(results) > 0
        assert all(isinstance(r, IndicatorResult) for r in results)

    def test_search_requires_name_for_charts(self):
        """search(kind='chart') without name raises ValueError."""
        with pytest.raises(ValueError, match="'name' is required"):
            search(kind="chart")

    def test_search_requires_name_for_indicators(self):
        """search(kind='indicator') without name raises ValueError."""
        with pytest.raises(ValueError, match="'name' is required"):
            search(kind="indicator")

    def test_search_invalid_kind(self):
        """search() with invalid kind raises ValueError."""
        with pytest.raises(ValueError, match="Invalid kind"):
            search("x", kind="invalid")  # ty: ignore[invalid-argument-type]


class TestQuickFetch:
    """Test the fetch() convenience function from quick.py."""

    @pytest.mark.integration
    def test_fetch_chart_slug(self):
        """fetch() with a chart slug returns a ChartTable."""
        tb = fetch("life-expectancy")
        assert isinstance(tb, ChartTable)
        assert len(tb) > 0

    @pytest.mark.integration
    def test_fetch_chart_url(self):
        """fetch() with a full grapher URL returns a ChartTable."""
        tb = fetch("https://ourworldindata.org/grapher/life-expectancy")
        assert isinstance(tb, ChartTable)
        assert len(tb) > 0

    @pytest.mark.integration
    def test_fetch_table_path(self):
        """fetch() with a catalog table path returns a Table."""
        # Find a valid table path first
        results = search("population", kind="table")
        assert len(results) > 0
        path = results[0].path
        assert path is not None
        tb = fetch(path)
        assert isinstance(tb, Table)
        assert len(tb) > 0

    def test_fetch_invalid_path(self):
        """fetch() with an invalid path raises ValueError."""
        with pytest.raises(ValueError, match="Invalid path format"):
            fetch("!!!invalid")


class TestResponseSetUI:
    """Test set_ui_advanced() and set_ui_basic() on ResponseSet."""

    def test_set_ui_advanced(self):
        """set_ui_advanced() sets _ui_advanced = True."""
        rs = ResponseSet(items=[1, 2], query="test", base_url="https://example.com")
        result = rs.set_ui_advanced()
        assert rs._ui_advanced is True
        # Returns self for chaining
        assert result is rs

    def test_set_ui_basic(self):
        """set_ui_basic() sets _ui_advanced = False."""
        rs = ResponseSet(items=[1, 2], query="test", base_url="https://example.com")
        rs.set_ui_advanced()
        assert rs._ui_advanced is True
        result = rs.set_ui_basic()
        assert rs._ui_advanced is False
        # Returns self for chaining
        assert result is rs

    def test_to_frame_all_fields_arg_overrides_instance(self):
        """to_frame(all_fields=True) shows all fields even when _ui_advanced is False."""
        from pydantic import BaseModel

        class MockResult(BaseModel):
            title: str
            description: str
            version: str
            path: str
            extra: int

        items = [MockResult(title="A", description="desc", version="2024", path="p", extra=42)]
        rs = ResponseSet(items=items, query="test", base_url="https://example.com")

        # Default (basic) — only key fields
        df_basic = rs.to_frame()
        assert "extra" not in df_basic.columns
        assert "title" in df_basic.columns

        # all_fields=True — all fields shown
        df_adv = rs.to_frame(all_fields=True)
        assert "extra" in df_adv.columns
        assert df_adv["extra"].iloc[0] == 42

        # Instance _ui_advanced should not have changed
        assert rs._ui_advanced is False

    def test_to_frame_advanced_false_overrides_instance(self):
        """to_frame(all_fields=False) shows basic fields even when _ui_advanced is True."""
        from pydantic import BaseModel

        class MockResult(BaseModel):
            title: str
            description: str
            version: str
            path: str
            extra: int

        items = [MockResult(title="A", description="desc", version="2024", path="p", extra=42)]
        rs = ResponseSet(items=items, query="test", base_url="https://example.com")
        rs.set_ui_advanced()

        # Instance is advanced, but arg overrides to basic
        df = rs.to_frame(all_fields=False)
        assert "extra" not in df.columns
        assert "title" in df.columns

        # Instance _ui_advanced should still be True
        assert rs._ui_advanced is True


class TestIndicatorsSearchParams:
    """Test indicator search with sort_by and latest parameters."""

    @pytest.mark.integration
    def test_indicators_search_latest(self):
        """latest=True deduplicates indicators by namespace/dataset/column."""
        client = Client()
        all_results = client.indicators.search("population")
        latest_results = client.indicators.search("population", latest=True)

        assert len(latest_results) > 0
        assert len(latest_results) <= len(all_results)

    @pytest.mark.integration
    def test_indicators_search_sort_by_relevance(self):
        """Default sort_by='relevance' returns results (sanity check)."""
        client = Client()
        results = client.indicators.search("gdp per capita", sort_by="relevance")

        assert isinstance(results, ResponseSet)
        assert len(results) > 0
        assert all(isinstance(r, IndicatorResult) for r in results)
