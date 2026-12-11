import pandas as pd
import pytest

from apps.wizard.app_pages.fasttrack import load
from apps.wizard.app_pages.fasttrack.load import ValidationError, parse_data_from_sheets


def test_parse_data_from_sheets_rejects_duplicate_country_year_keys():
    data = pd.DataFrame(
        {
            "country": ["Taiwan", "Taiwan", "Zimbabwe"],
            "year": [2023, 2023, 2023],
            "value": [1, 2, 3],
        }
    )

    with pytest.raises(ValidationError, match="Duplicate keys found"):
        parse_data_from_sheets(data)


def test_parse_data_from_sheets_allows_duplicate_country_year_with_different_dimensions():
    data = pd.DataFrame(
        {
            "country": ["Taiwan", "Taiwan"],
            "year": [2023, 2023],
            "dim_scenario": ["low", "high"],
            "value": [1, 2],
        }
    )

    parsed = parse_data_from_sheets(data)

    assert parsed.index.names == ["country", "year"]
    assert list(parsed["dim_scenario"]) == ["low", "high"]


def _sheets(dataset_license: tuple[str, str], origin_license: tuple[str, str]):
    dataset_meta = pd.DataFrame(
        [
            ["title", "Test"],
            ["short_name", "test"],
            ["version", "latest"],
            ["license_name", dataset_license[0]],
            ["license_url", dataset_license[1]],
            ["updated", "2026-01-01"],
        ]
    )
    variables_meta = pd.DataFrame({"short_name": ["value"], "title": ["Value"]})
    origins_meta = pd.DataFrame(
        [
            ["producer", "Producer"],
            ["title", "Data product"],
            ["license.name", origin_license[0]],
            ["license.url", origin_license[1]],
        ]
    )
    return dataset_meta, variables_meta, origins_meta


def test_parse_metadata_from_sheets_puts_the_dataset_license_in_the_origin():
    dataset_meta, _, origin = load.parse_metadata_from_sheets(*_sheets(("CC BY 4.0", "https://a.org"), ("", "")))

    assert not dataset_meta.licenses
    assert origin.license is not None
    assert (origin.license.name, origin.license.url) == ("CC BY 4.0", "https://a.org")


def test_parse_metadata_from_sheets_keeps_the_origin_license():
    _, _, origin = load.parse_metadata_from_sheets(*_sheets(("CC BY 4.0", "https://a.org"), ("CC0", "https://b.org")))

    assert origin.license is not None
    assert (origin.license.name, origin.license.url) == ("CC0", "https://b.org")


def test_load_existing_owners_reads_them_from_the_grapher_metadata(tmp_path, monkeypatch):
    monkeypatch.setattr(load, "STEP_DIR", tmp_path)
    meta_path = tmp_path / "data" / "grapher" / "fasttrack" / "latest" / "my_dataset.meta.yml"
    meta_path.parent.mkdir(parents=True)
    meta_path.write_text("dataset:\n  title: My dataset\n  owners:\n    - Ana\n    - Bo\n")

    assert load.load_existing_owners("fasttrack", "latest", "my_dataset") == ["Ana", "Bo"]
    # A new dataset has no metadata file yet, so no owners.
    assert load.load_existing_owners("fasttrack", "latest", "new_dataset") == []
