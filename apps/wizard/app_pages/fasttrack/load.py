"""Functions and variables to load data from CSV and Google Sheets.

Relies on Streamlit to print messages.
"""

import concurrent.futures
import datetime as dt
import json
import urllib.error
import urllib.parse
from typing import Any

import pandas as pd
import streamlit as st
import yaml
from owid.catalog import (
    DatasetMeta,
    License,
    Origin,
    VariableMeta,
    VariablePresentationMeta,
)
from owid.catalog.utils import underscore

from apps.wizard.app_pages.fasttrack.utils import _decrypt
from etl.grapher.helpers import INT_TYPES
from etl.paths import SNAPSHOTS_DIR, STEP_DIR
from etl.snapshot import SnapshotMeta

# these IDs are taken from template sheet, they will be different if someone
# creates a new sheet from scratch and use those names
SHEET_TO_GID = {
    "data": 409110122,
    "raw_data": 901452831,
    "variables_meta": 777328216,
    "dataset_meta": 1719161864,
    "origins_meta": 279169148,
}


def load_existing_owners(namespace: str, version: str, short_name: str) -> list[str]:
    """Load the owners in the dataset's grapher .meta.yml (none if the dataset is new)."""
    path = STEP_DIR / "data" / "grapher" / namespace / version / f"{short_name}.meta.yml"
    if not path.exists():
        return []
    meta = yaml.safe_load(path.read_text()) or {}
    return list((meta.get("dataset") or {}).get("owners") or [])


def load_existing_sheets_from_snapshots() -> list[dict[str, Any]]:
    """Load available sheets from local environment."""
    existing_sheets = []
    for path in (SNAPSHOTS_DIR / "fasttrack").rglob("*.dvc"):
        try:
            meta = SnapshotMeta.load_from_yaml(path)
        except AssertionError:
            # legacy source-only fasttrack snapshots (no origin) are no longer supported
            continue

        if not meta.origin:
            continue

        # exclude local CSVs
        if meta.origin.version_producer == "Local CSV":
            continue

        assert meta.origin.url_download
        url = meta.origin.url_download
        date_accessed = meta.origin.date_accessed

        # decrypt URLs if private
        if not meta.is_public:
            url = _decrypt(url)

        existing_sheets.append(
            {
                "label": f"{meta.name} / {meta.version}",
                "value": url,
                "is_public": meta.is_public,
                "date_accessed": str(date_accessed),
                "owners": load_existing_owners(str(meta.namespace), str(meta.version), str(meta.short_name)),
            }
        )

    # sort them by date accessed
    existing_sheets.sort(key=lambda m: m["date_accessed"], reverse=True)  # ty: ignore

    return existing_sheets


@st.cache_data(show_spinner=False)
def load_data_from_csv(uploaded_file):
    print("RUNNING FOR SHEETS")
    # Read CSV file as a dataframe
    st.write("Importing CSV...")
    # sep=None autodetects separators
    csv_df = pd.read_csv(uploaded_file, sep=None)  # ty: ignore

    try:
        # Parse dataframe
        st.write("Parsing data...")
        data = parse_data_from_csv(csv_df)

        # Obtain dataset and other objects. Use the parsed data's columns (which exclude
        # fully-empty trailing columns) so metadata stays aligned with the data.
        st.write("Parsing metadata...")
        dataset_meta, variables_meta_dict, origin = parse_metadata_from_csv(
            uploaded_file.name,
            data.columns,
        )
    except ValidationError as e:
        st.exception(e)
        st.stop()

    # Success message
    st.success("Data imported from CSV")

    return data, dataset_meta, variables_meta_dict, origin


@st.cache_data(show_spinner=False)
def load_data_from_sheets(sheets_url, _status):
    """First step to load data."""
    # Show status progress as we import data
    st.info(
        """
        Note that Google Sheets refreshes its published version every 5 minutes, so you may need to wait a bit after you update your data.
        """
    )
    # Sanity check
    st.write("Sanity checks...")
    if "?output=csv" not in sheets_url:
        st.exception(
            ValidationError(
                f"URL does not contain `?output=csv`. Have you published it as CSV and not as HTML by accident? URL was {sheets_url}"
            )
        )
        _status.update(state="error")
        st.stop()
    else:
        try:
            # Import data from Google Sheets
            st.write(f"Importing [sheet]({sheets_url.replace('?output=csv', '')})...")
            google_sheets = import_google_sheets(sheets_url)
            # TODO: it would make sense to repeat the import until we're sure that it has been updated
            # we wouldn't risk importing data that is not up to date then
            # the question is how much can we trust the timestamp in the published version

            # Parse data into dataframe
            st.write("Parsing data...")
            data = parse_data_from_sheets(google_sheets["data"])

            # Obtain dataset and other objects
            st.write("Creating dataset...")
            dataset_meta, variables_meta_dict, origin = parse_metadata_from_sheets(
                google_sheets["dataset_meta"],
                google_sheets["variables_meta"],
                google_sheets["origins_meta"],
            )

        except urllib.error.HTTPError:
            st.exception(
                ValidationError(
                    "Sheet not found, have you copied the template? Creating new Google Sheets document or new "
                    "sheets with the same name in the existing document does not work."
                )
            )
            _status.update(state="error")
            st.stop()
        except ValidationError as e:
            st.exception(e)
            st.stop()
        else:
            st.success(
                f"Data imported (sheet refreshed {_last_updated_before_minutes(google_sheets['dataset_meta'])} minutes ago)"
            )

    return data, dataset_meta, variables_meta_dict, origin


###################################
## CSV ############################
###################################
def parse_data_from_csv(csv_df: pd.DataFrame) -> pd.DataFrame:
    data = parse_data_from_sheets(csv_df)

    # underscore columns from CSV
    data.columns = [underscore(col) for col in data.columns]

    return data


def parse_metadata_from_csv(
    filename: str, columns: list[str]
) -> tuple[DatasetMeta, dict[str, VariableMeta], Origin | None]:
    filename = filename.replace(".csv", "")
    title = f"DRAFT {filename}"
    dataset_dict: dict[str, Any] = {
        "title": title,
        "short_name": underscore(filename),
        "version": "latest",
        "namespace": "fasttrack",
        "description": "",
    }

    variables_dict = {
        underscore(col): {
            "title": col,
            "unit": "",
        }
        for col in columns
        if col.lower() not in ("country", "year", "entity")
    }

    origin = Origin(
        title="Unknown",
        citation_full="Unknown",
        producer="Unknown",
        version_producer="Local CSV",
        url_main="https://unknown.com",
        date_accessed=str(dt.date.today()),
        date_published=str(dt.date.today()),  # ty: ignore
    )

    return DatasetMeta(**dataset_dict), {k: VariableMeta(**v) for k, v in variables_dict.items()}, origin  # ty: ignore


###################################
## SHEETS
###################################
class ValidationError(Exception):
    pass


def _fetch_url_or_empty_dataframe(url, **kwargs):
    try:
        return pd.read_csv(url, **kwargs)
    except urllib.error.HTTPError:
        return pd.DataFrame()


def import_google_sheets(url: str) -> dict[str, Any]:
    # read dataset first to check if we're using data_url instead of data sheet
    dataset_meta = pd.read_csv(f"{url}&gid={SHEET_TO_GID['dataset_meta']}", header=None)
    data_url = _get_data_url(dataset_meta, url)

    with concurrent.futures.ThreadPoolExecutor() as executor:
        data_future = executor.submit(lambda x: pd.read_csv(x), data_url)
        variables_meta_future = executor.submit(lambda x: pd.read_csv(x), f"{url}&gid={SHEET_TO_GID['variables_meta']}")
        origins_meta_future = executor.submit(
            lambda url: _fetch_url_or_empty_dataframe(url, header=None), f"{url}&gid={SHEET_TO_GID['origins_meta']}"
        )

    return {
        "data": data_future.result(),
        "variables_meta": variables_meta_future.result(),
        "dataset_meta": dataset_meta,
        "origins_meta": origins_meta_future.result(),
    }


def parse_data_from_sheets(data_df: pd.DataFrame) -> pd.DataFrame:
    # drop empty rows
    data_df = data_df.dropna(how="all")

    # drop fully empty columns (e.g. pandas-named `Unnamed: N` from a stray trailing comma)
    data_df = data_df.dropna(axis=1, how="all")

    # lowercase columns names
    for col in data_df.columns:
        if col.lower() in ("entity", "year", "country"):
            data_df.rename(columns={col: col.lower()}, inplace=True)

    if "entity" in data_df.columns:
        data_df = data_df.rename(columns={"entity": "country"})

    if "year" not in data_df.columns:
        raise ValidationError("Missing column 'year' in data")

    if "country" not in data_df.columns:
        raise ValidationError("Missing column 'country' in data")

    # check types
    if data_df.year.dtype not in INT_TYPES and not _is_valid_date(data_df.year):
        raise ValidationError("Column 'year' should be integer or date")

    _validate_unique_keys(data_df)

    return data_df.set_index(["country", "year"])


def _validate_unique_keys(data_df: pd.DataFrame) -> None:
    key_columns = ["country", "year"] + [col for col in data_df.columns if col.startswith("dim_")]
    duplicated_keys = data_df.loc[data_df.duplicated(subset=key_columns, keep=False), key_columns]

    if duplicated_keys.empty:
        return

    sample = duplicated_keys.drop_duplicates().head(20)
    sample_text = sample.to_string(index=False)
    extra = (
        "" if len(duplicated_keys) <= 20 else f"\n\nShowing the first 20 duplicated rows out of {len(duplicated_keys)}."
    )
    raise ValidationError(
        "Duplicate keys found in the incoming data. Each row must have a unique "
        f"combination of {', '.join(key_columns)}.\n\n{sample_text}{extra}"
    )


def _is_valid_date(series: pd.Series) -> bool:
    # Try converting the series to datetime
    converted = pd.to_datetime(series, errors="coerce")
    # Check if there are any NaT (invalid dates)
    return bool(converted.notna().all())


def _parse_origins(origins_meta_df: pd.DataFrame) -> Origin | None:
    if origins_meta_df.empty:
        return None

    origins = origins_meta_df.set_index(0).T.to_dict(orient="records")

    if not origins:
        return None

    assert len(origins) == 1, "Only one source is supported for now"
    origin = origins[0]

    origin = _prune_empty(origin)  # ty: ignore

    # parse license fields
    if origin.get("license.name") or origin.get("license.url"):
        origin["license"] = License(name=origin.pop("license.name", None), url=origin.pop("license.url", None))

    return Origin(**origin)


def _parse_dataset(dataset_meta_df: pd.DataFrame) -> tuple[DatasetMeta, License]:
    dataset_dict = _prune_empty(dataset_meta_df.set_index(0)[1].to_dict())  # ty: ignore
    dataset_dict["namespace"] = "fasttrack"  # or should it be owid? or institution specific?
    dataset_dict.pop("updated")
    dataset_dict.pop("external_csv", None)
    dataset_dict.setdefault("description", "")

    try:
        if dataset_dict["version"] != "latest":
            dt.datetime.strptime(dataset_dict["version"], "%Y-%m-%d")
    except ValueError:
        raise ValidationError(f"Version `{dataset_dict['version']}` is not in YYYY-MM-DD format")

    # manadatory dataset fields
    for key in ("title", "short_name", "version"):
        if key not in dataset_dict:
            raise ValidationError(f"Missing mandatory field '{key}' from sheet 'dataset_meta'")

    # deprecated field
    dataset_dict.pop("sources", None)

    license = License(name=dataset_dict.pop("license_name", None), url=dataset_dict.pop("license_url", None))

    return DatasetMeta(**dataset_dict), license


def _parse_variables(variables_meta_df: pd.DataFrame) -> dict[str, VariableMeta]:
    variables_meta_df = variables_meta_df.dropna(subset=["short_name"])

    variables_list = [_prune_empty(v) for v in variables_meta_df.to_dict(orient="records")]  # ty: ignore

    # default variable values
    for variable in variables_list:
        variable.setdefault("unit", "")

    # move display.* columns to display object
    for variable in variables_list:
        for k in list(variable.keys()):
            if k.startswith("display."):
                variable.setdefault("display", {})[k[8:]] = variable.pop(k)

    out = {}
    for variable in variables_list:
        # sources field is deprecated
        variable.pop("sources", None)
        short_name = variable.pop("short_name")

        if variable.get("presentation"):
            variable["presentation"] = VariablePresentationMeta(**json.loads(variable["presentation"]))

        var_meta = VariableMeta(**variable)

        out[short_name] = var_meta

    return out


def parse_metadata_from_sheets(
    dataset_meta_df: pd.DataFrame,
    variables_meta_df: pd.DataFrame,
    origins_meta_df: pd.DataFrame,
) -> tuple[DatasetMeta, dict[str, VariableMeta], Origin]:
    origin = _parse_origins(origins_meta_df)
    if origin is None:
        raise ValidationError(
            "Fasttrack now requires Origin metadata; the legacy 'sources_meta' sheet is no longer supported."
        )
    dataset_meta, license = _parse_dataset(dataset_meta_df)
    # The license belongs in the origin; the license cells on the sheet's `dataset_meta` tab are only a fallback.
    if not origin.license and license:
        origin.license = license
    variables_meta_dict = _parse_variables(variables_meta_df)

    return dataset_meta, variables_meta_dict, origin


def _prune_empty(d: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in d.items() if v is not None and v != "" and not pd.isnull(v)}


def _get_data_url(dataset_meta: pd.DataFrame, url: str) -> str:
    """Get data url from dataset_meta field or use data sheet if dataset_meta is empty."""
    data_url = dataset_meta.set_index(0)[1].to_dict().get("external_csv")

    if data_url and not pd.isnull(data_url):
        # Validate the external CSV URL
        try:
            parsed = urllib.parse.urlparse(data_url)
            if not parsed.scheme or not parsed.netloc:
                raise ValidationError(f"Invalid URL format in cell external_csv: {data_url}")
        except Exception:
            raise ValidationError(f"Invalid URL format in cell external_csv: {data_url}")

        # files on Google Drive need modified link for downloading raw csv
        if "drive.google.com" in data_url:
            data_url = (
                data_url.replace("file/d/", "uc?id=")
                .replace("/view?usp=share_link", "&export=download")
                .replace("/view?usp=sharing", "&export=download")
            )
    else:
        # use data sheet
        data_url = f"{url}&gid={SHEET_TO_GID['data']}"

    return data_url


def _last_updated_before_minutes(dataset_meta: pd.DataFrame) -> int:
    updated = dataset_meta.set_index(0)[1].loc["updated"]
    if pd.isnull(updated):
        return 0
    else:
        td = pd.Timestamp.now(tz="UTC") - pd.to_datetime(
            dataset_meta.set_index(0)[1].loc["updated"], dayfirst=True, utc=True
        )
        return int(td.total_seconds() / 60)
