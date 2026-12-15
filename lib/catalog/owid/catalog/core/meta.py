#
#  meta.py
#
#  Metadata helpers.
#

import dataclasses
import datetime as dt
import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, is_dataclass
from pathlib import Path
from typing import Any, Literal, NewType, NoReturn, NotRequired, Required, Self, TypedDict, TypeVar

import mistune
import pandas as pd
import yaml
from dataclasses_json import DataClassJsonMixin

from owid.catalog.core import jinja
from owid.catalog.core.utils import dataclass_from_dict, hash_any, parse_numeric_list, pruned_json

SOURCE_EXISTS_OPTIONS = Literal["fail", "append", "replace"]

VARIABLE_TYPE = Literal["float", "int", "mixed", "string", "ordinal", "categorical"]

YearDateLatest = NewType("YearDateLatest", str)


T = TypeVar("T")


class MetaBase(DataClassJsonMixin):
    """Base class for all metadata objects in the catalog.

    Provides common functionality for metadata serialization, hashing, comparison,
    and persistence. All metadata classes (DatasetMeta, TableMeta, VariableMeta, etc.)
    inherit from this base class.

    Key features:

    - JSON serialization/deserialization
    - Deterministic hashing for deduplication
    - Deep copying support
    - File persistence (save/load)
    - Dictionary conversion

    Example:
        ```python
        from owid.catalog import DatasetMeta

        # Create metadata
        meta = DatasetMeta(title="GDP Data", short_name="gdp")

        # Save to file
        meta.save("metadata.json")

        # Load from file
        loaded = DatasetMeta.load("metadata.json")

        # Convert to dictionary
        d = meta.to_dict()

        # Create deep copy
        copy = meta.copy(deep=True)
        ```
    """

    def __hash__(self):
        """Hash that uniquely identifies an object (without needing frozen dataclass).

        Returns:
            Deterministic hash value for the object.
        """
        return hash_any(self)

    def __eq__(self, other: Self) -> bool:  # ty: ignore
        """Check equality based on hash values.

        Args:
            other: Object to compare with.

        Returns:
            True if both objects have the same hash, False otherwise.
        """
        if not isinstance(other, self.__class__):
            return False
        return self.__hash__() == other.__hash__()

    def to_dict(self, encode_json: bool = False) -> dict[str, Any]:  # ty: ignore
        """Convert metadata object to dictionary.

        Args:
            encode_json: If True, encodes values for JSON serialization.

        Returns:
            Dictionary representation of the metadata.

        Example:
            ```python
            meta = DatasetMeta(title="GDP", short_name="gdp")
            d = meta.to_dict()
            print(d["title"])  # "GDP"
            ```
        """
        return super().to_dict(encode_json=encode_json)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> T:  # ty: ignore
        """Create metadata object from dictionary.

        Args:
            d: Dictionary with metadata fields.

        Returns:
            New metadata object of the appropriate type.

        Example:
            ```python
            d = {"title": "GDP", "short_name": "gdp"}
            meta = DatasetMeta.from_dict(d)
            ```

        Note:
            This uses a custom implementation that's significantly faster than
            the default dataclasses_json method.
        """
        # NOTE: this is much faster than using dataclasses_json
        return dataclass_from_dict(cls, d)  # ty: ignore

    def update(self, **kwargs: dict[str, Any]) -> None:
        """Update metadata fields with new values.

        Args:
            **kwargs: Field names and their new values. None values are ignored.

        Example:
            ```python
            meta = DatasetMeta(title="GDP")
            meta.update(title="GDP Data", description="Annual GDP figures")
            ```
        """
        for key, value in kwargs.items():
            if value is not None:
                setattr(self, key, value)

    def copy(self, deep: bool = True) -> Self:
        """Create a copy of the metadata object.

        Args:
            deep: If True, creates a deep copy (copies nested objects).
                If False, creates a shallow copy.

        Returns:
            Copy of the metadata object.

        Example:
            ```python
            original = DatasetMeta(title="GDP")
            copy = original.copy(deep=True)
            copy.title = "Population"  # Doesn't affect original
            ```
        """
        if not deep:
            return dataclasses.replace(self)  # ty: ignore
        else:
            return _deepcopy_dataclass(self)

    def save(self, filename: str | Path) -> None:
        """Save metadata to a JSON file.

        Args:
            filename: Path where the metadata should be saved.

        Example:
            ```python
            meta = DatasetMeta(title="GDP")
            meta.save("dataset_meta.json")
            ```
        """
        filename = Path(filename).as_posix()
        with open(filename, "w") as ostream:
            json.dump(self.to_dict(), ostream, indent=2, default=str)

    @classmethod
    def load(cls, filename: str) -> Self:
        """Load metadata from a JSON file.

        Args:
            filename: Path to the JSON file containing metadata.

        Returns:
            Metadata object loaded from the file.

        Example:
            ```python
            meta = DatasetMeta.load("dataset_meta.json")
            print(meta.title)
            ```
        """
        with open(filename) as istream:
            return cls.from_dict(json.load(istream))


@pruned_json
@dataclass(eq=False)
class License(MetaBase):
    """License information for data products.

    Stores licensing details for datasets and variables, including the license
    name and URL to the full license text.

    Attributes:
        name: License name (e.g., "CC BY 4.0", "MIT", "Public Domain").
        url: URL to the full license text or information page.

    Example:
        ```python
        from owid.catalog import License

        # Creative Commons license
        license = License(
            name="CC BY 4.0",
            url="https://creativecommons.org/licenses/by/4.0/"
        )

        # Check if license is defined
        if license:
            print(f"Licensed under: {license.name}")
        ```
    """

    name: str | None = None
    url: str | None = None

    def __bool__(self):
        """Check if license has any information defined.

        Returns:
            True if either name or url is set, False otherwise.
        """
        return bool(self.name or self.url)


@pruned_json
@dataclass(eq=False)
class Origin(MetaBase):
    """Comprehensive metadata about the origin of a data product.

    Origin provides detailed provenance information for datasets, including
    producer details, citations, URLs, publication dates, and licensing. This is
    the modern replacement for the legacy `Source` class.

    Attributes:
        producer: Name of the institution or author(s) that produced the data
            (e.g., "World Bank", "United Nations").
        title: Title of the original data product.
        description: Description of the data product and its methodology.
        title_snapshot: Title of the specific data subset extracted from the product.
            Only use if different from `title`.
        description_snapshot: Description of the snapshot subset. Use when the
            snapshot differs from the full data product.
        citation_full: Complete citation for the data product in academic format.
        attribution: Name to use for attribution (e.g., "V-Dem Institute" instead
            of individual authors). Defaults to `producer` if not provided.
        attribution_short: Short form of attribution for space-constrained contexts.
        version_producer: Version number or identifier from the data producer
            (e.g., "v12", "2023.1").
        url_main: Authoritative URL for the dataset's main page.
        url_download: Direct URL to download the dataset.
        date_accessed: ISO-format date when the dataset was accessed (YYYY-MM-DD).
        date_published: Publication date (YYYY-MM-DD), year (YYYY), or "latest"
            for continuously updated datasets.
        license: License information for the data product.

    Example:
        ```python
        from owid.catalog import Origin, License

        # Comprehensive origin metadata
        origin = Origin(
            producer="World Bank",
            title="World Development Indicators",
            description="Annual indicators of development",
            attribution_short="World Bank",
            version_producer="2024",
            url_main="https://datatopics.worldbank.org/world-development-indicators/",
            url_download="https://databank.worldbank.org/data/download/WDI_CSV.zip",
            date_accessed="2024-01-15",
            date_published="2024",
            license=License(
                name="CC BY 4.0",
                url="https://creativecommons.org/licenses/by/4.0/"
            )
        )

        # Minimal origin (only required fields)
        origin_minimal = Origin(
            producer="UN",
            title="Population Data"
        )
        ```

    Raises:
        ValueError: If `date_published` is not a valid year, date, or "latest".
    """

    # Producer name
    # Name of the institution or the author(s) that produced the data product.
    producer: str
    # Title of the original data product
    title: str
    # Description of the data product
    description: str | None = None
    # Title of the snapshot
    # Subset of data that we extract from the data product. Only fill if it does not coincide with the title of the data product.
    title_snapshot: str | None = None
    # Description of the snapshot
    # Subset of data that we extract from the data product). Only when the data product and the snapshot do not coincide, the description_snapshot
    # will contain additional information to the description of the data product.
    description_snapshot: str | None = None
    # The full citation
    citation_full: str | None = None
    # These will be often empty and then producer is used instead, but for the (relatively common) cases
    # where the data product is more famous than the authors we would use this (e.g. VDEM instead of the first authors)
    attribution: str | None = None
    attribution_short: str | None = None
    # This is also often empty but if not then it will be part of the short citation (e.g. for VDEM)
    version_producer: str | None = None
    # The authorative URL of the dataset
    url_main: str | None = None
    # Direct URL to download the dataset
    url_download: str | None = None
    # Date when the dataset was accessed
    date_accessed: str | None = None
    # Publication date or, if the exact date is not known, publication year
    date_published: YearDateLatest | None = None
    # License of the dataset
    license: License | None = None

    def __post_init__(self):
        """Validate and normalize date_published field.

        Raises:
            ValueError: If date_published is not a valid year, date, or "latest".
        """
        if self.date_published:
            # convert date or int to string
            if isinstance(self.date_published, (dt.date, int)):
                self.date_published = YearDateLatest(str(self.date_published))

            if self.date_published != "latest" and not is_year_or_date(self.date_published):
                raise ValueError("date_published should be either a year or a date or latest")


# Minor is for cases where we only harmonized the countries or similar
# Major is for cases where we do more, like create new aggregations, combine multiple indicators, etc.
PROCESSING_LEVELS = Literal["minor", "major"]

# Hierarchy of processing levels.
PROCESSING_LEVELS_ORDER = {
    "minor": 1,
    "major": 2,
}


@pruned_json
@dataclass(eq=False)
class FaqLink(MetaBase):
    gdoc_id: str
    fragment_id: str


GrapherConfig = dict[str, Any]


@pruned_json
@dataclass(eq=False)
class VariablePresentationMeta(MetaBase):
    # Any fields of grapher config can be set here - title and subtitle *should* be set whenever possible
    grapher_config: GrapherConfig | None = None
    # The text for the header of the data page
    title_public: str | None = None
    # Shown next to title to differentiate similar indicators e.g. "future projections" or "historical values"
    title_variant: str | None = None
    # Shown next to title to differentiate similar indicators e.g. "WHO" or "IHME"
    attribution_short: str | None = None
    # A short text to use to credit the source e.g. at the bottom of charts. Autofilled from the list of origins (see below). Semicolon separated if there are multiple.
    attribution: str | None = None
    # List of topic tags
    topic_tags: list[str] = field(default_factory=list)

    # Fields that are more work to add but of high value

    # List of google doc ids + fragment id
    faqs: list[FaqLink] = field(default_factory=list)


_MARKDOWN_LIST_MARKER = re.compile(r"([-*+]|\d+[.)])\s")


def _collapse_description_key_item(item: str) -> str:
    """Collapse a multi-line bullet item into a single line, the way the old
    renderer effectively did (it unwrapped paragraphs inside list items, so
    line and paragraph breaks displayed as plain spaces). Lines starting a
    markdown list are kept and indented, as those rendered as nested lists.
    """
    parts: list[str] = []
    for raw_line in item.split("\n"):
        line = raw_line.strip()
        if not line:
            continue
        if not parts:
            parts.append(line)
        elif _MARKDOWN_LIST_MARKER.match(line):
            parts.append("\n  " + line)
        else:
            parts.append(" " + line)
    return "".join(parts)


# A crude bound on `description_key` authored as a list of bullets. It is meant to exclude an
# obviously broken value, not to encode an editorial limit: the longest list authored in the
# repo has 13 bullets and the longest published anywhere is 19, so 50 leaves plenty of room.
# Other user-facing metadata fields with equally obvious bounds (indicator title length,
# `description_short` length, unit length) can be guarded the same way — a named constant plus
# a call to `_reject_metadata_value`.
#
# This is a backstop, not the primary defence. A list arriving here is legal by design (YAML
# authoring sugar), so no check at this point can tell corruption from content by type alone;
# `Markdown` below stops the corruption being constructible in the first place, and this bound
# only catches what reaches a write path from somewhere the type cannot see — an admin API
# payload, a DB row, a list built in a loop.
DESCRIPTION_KEY_MAX_ITEMS = 50


_CHARACTER_EXPLOSION_HINT = (
    "The most likely cause is a markdown string that was split into its characters, e.g. "
    "`list(description_key)`. Pass the value through unchanged when it is already a string, "
    "instead of rebuilding it as a list."
)


def _is_character_explosion(bullets: list[str]) -> bool:
    """Whether a bullet list is in fact a string that was iterated character by character.

    This is an exact signature rather than a heuristic: `list(some_string)` yields items that
    are *every one* a single character, so there is no threshold to tune and nothing to judge.
    Real content never looks like this — a "bullet list" whose every bullet is one character
    carries no text either way.
    """
    return len(bullets) >= 2 and all(len(bullet) == 1 for bullet in bullets)


def _reject_metadata_value(field_name: str, problem: str, context: str | None, hint: str) -> NoReturn:
    """Raise for a metadata value that fails one of the sanity bounds above."""
    where = f" of {context}" if context else ""
    raise ValueError(f"Pathological `{field_name}`{where}: {problem}. {hint}")


def validate_description_key_list(items: list[str], context: str | None = None) -> None:
    """Reject a `description_key` list that cannot plausibly be real content.

    A `description_key` can be authored as a list of bullets, which is joined into a markdown
    string on the way out. Nothing about that conversion notices when the "list" is in fact one
    item per character, so a corrupted value used to be published to readers silently.

    Empty items are ignored, because they are dropped by `description_key_to_string`
    too — Jinja conditionals routinely render a bullet to nothing.

    Args:
        items: the bullets, as authored.
        context: what is being validated (catalog path, indicator or view), quoted in
            the error so the offending indicator is identifiable.

    Raises:
        ValueError: if the list is far longer than any real bullet list.
    """
    bullets = [str(item).strip() for item in items if item and str(item).strip()]

    # Corruption below the cap: a short string exploded into characters (e.g. a 16-character
    # value assembled as a plain dict, which never passes through `Markdown`).
    if _is_character_explosion(bullets):
        _reject_metadata_value(
            "description_key",
            f"all {len(bullets)} of its bullets are a single character",
            context,
            _CHARACTER_EXPLOSION_HINT,
        )

    if len(bullets) > DESCRIPTION_KEY_MAX_ITEMS:
        _reject_metadata_value(
            "description_key",
            f"{len(bullets)} bullets, far more than the {DESCRIPTION_KEY_MAX_ITEMS} a real list ever has",
            context,
            f"{_CHARACTER_EXPLOSION_HINT} If the bullets really are content, raise `DESCRIPTION_KEY_MAX_ITEMS`.",
        )


class Markdown(str):
    """A markdown string that refuses to be iterated character by character.

    `description_key` is authored as a list of bullets but published as markdown, and a step
    reading one has to cope with either shape. That is easy to get wrong in a way no type
    checker flags: `list(some_markdown_string)` is valid Python that yields one item per
    character, and every write path then rejoined those characters into convincing markdown —
    which is how ~2,900 one-character bullets reached readers.

    A bound on the resulting list can only judge the damage after the fact, and cannot
    distinguish it from real content by type. Refusing to iterate makes the mistake a
    `TypeError` on the line that writes it instead.

    Everything else a caller does with a string still works: slicing, `len`, `.strip()`,
    `.splitlines()`, f-strings, `in`, concatenation, `json.dumps`, copying, pickling.
    """

    __slots__ = ()

    def __iter__(self):
        raise TypeError(
            "description_key is a markdown string, not a list of bullets — iterating it yields "
            "one item per character. Pass the value through unchanged, or use .splitlines()."
        )


# PyYAML picks representers by exact type, so a str subclass would otherwise raise
# RepresenterError on `yaml.safe_dump`. Dump it as the plain string it is.
yaml.add_representer(Markdown, lambda dumper, data: dumper.represent_str(str(data)), Dumper=yaml.SafeDumper)
yaml.add_representer(Markdown, lambda dumper, data: dumper.represent_str(str(data)), Dumper=yaml.Dumper)


def description_key_to_string(items: list[str]) -> str | None:
    """Convert a legacy description_key list of bullet points into a single
    markdown string.

    The conversion preserves how the grapher rendered lists before
    description_key became free-form markdown: a single item was rendered as
    prose (full markdown, paragraphs included), several items as a bulleted
    list with line breaks inside items flattened.
    """
    cleaned = [item.strip() for item in items if item and item.strip()]

    # Every list -> string conversion passes through here, including paths that never reach a
    # write-path guard: `get_unique_description_key_points_from_indicators` stringifies when it
    # combines two indicators with different keys, so the result arrives downstream already a
    # str. Rejecting the exploded shape here covers those, and any conversion path added later.
    if _is_character_explosion(cleaned):
        _reject_metadata_value(
            "description_key",
            f"all {len(cleaned)} of its bullets are a single character",
            None,
            _CHARACTER_EXPLOSION_HINT,
        )

    if not cleaned:
        return None
    if len(cleaned) == 1:
        return Markdown(cleaned[0])
    return Markdown("\n".join("- " + _collapse_description_key_item(item) for item in cleaned))


@pruned_json
@dataclass(eq=False)
class Annotation(MetaBase):
    """A short note shown on charts of an indicator, optionally tied to entities and to a point or range in time."""

    # Markdown text, links allowed.
    text: str
    # Entities the note applies to; empty means the whole indicator.
    entities: list[str] = field(default_factory=list)
    # A year, or a "YYYY-MM-DD" date for daily, weekly, monthly or quarterly data. With `time_end` it is the start
    # of a range; neither means the whole series. `time_end: latest` ends the range at the last time of each
    # entity's data, filled in when the indicator is upserted.
    time: int | str | None = None
    time_end: int | str | None = None
    # Only for long garden tables: the values of extra index levels the note applies to. The grapher step
    # keeps the note only on the indicators of matching dimensions, and removes this field when flattening.
    dimensions: dict[str, Any] | None = None

    def __post_init__(self):
        if isinstance(self.entities, str):
            raise TypeError(f"Annotation `entities` must be a list, got the string {self.entities!r}.")
        self.time = _parse_annotation_time(self.time, self.text)
        if self.time_end != "latest":
            self.time_end = _parse_annotation_time(self.time_end, self.text)
        if self.time_end is not None and self.time is None:
            raise ValueError(f"Annotation sets `time_end` without `time`: {self.text!r}")
        if self.time_end not in (None, "latest"):
            if type(self.time) is not type(self.time_end):
                raise ValueError(f"Annotation mixes a year and a date in `time` and `time_end`: {self.text!r}")
            if self.time_end < self.time:  # ty: ignore[unsupported-operator]
                raise ValueError(f"Annotation has `time_end` before `time`: {self.text!r}")


def _parse_annotation_time(value: Any, text: str) -> int | str | None:
    """Normalize the time of an annotation to a year (int) or a "YYYY-MM-DD" date (str)."""
    if value is None or (isinstance(value, int) and not isinstance(value, bool)):
        return value
    # YAML reads unquoted dates as date objects
    if isinstance(value, dt.datetime):
        value = value.date()
    if isinstance(value, dt.date):
        return value.isoformat()
    if isinstance(value, str):
        # A year given as a string, e.g. injected with `yaml_params`
        if re.fullmatch(r"-?\d+", value):
            return int(value)
        if _is_iso_date(value):
            return value
    raise ValueError(f"Annotation time must be a year or a YYYY-MM-DD date, got {value!r}: {text!r}")


@pruned_json
@dataclass(eq=False)
class VariableMeta(MetaBase):
    """Allowed fields for `display` attribute used for grapher:
        name
        zeroDay
        timeInterval  # one of: day, week, month, quarter, year, decade
        includeInTable
        numDecimalPlaces
        conversionFactor
        entityAnnotationsMap
    Fields `unit` and `shortUnit` are copied from attributes `unit` and `short_unit`
    on VariableMeta object

    NOTE: consider using its own object for `display` instead of dict and also possibly
    underscoring fields and converting them back to camelCase before inserting to grapher
    """

    title: str | None = None
    # This shouldn't be used for data pages, use `description_short`, `description_key` or `description_processing` instead
    description: str | None = None
    # A 1-2 sentence description - used internally or as fallback for description_key
    description_short: str | None = None
    # How did the origin describe this variable?
    description_from_producer: str | None = None
    # Free-form markdown with the key information about the indicator, shown as
    # "What you should know about this data" on data pages. It can also be
    # authored as a list of bullet points (items may contain Jinja that must
    # render per-item), which is converted to a markdown list after Jinja
    # rendering in `update_variable_metadata` — the grapher only ever sees a
    # string.
    description_key: str | list[str] | None = None
    # Short notes shown on charts, e.g. a change in measurement for some entities and years. See `Annotation`.
    annotations: list[Annotation] = field(default_factory=list)
    origins: list[Origin] = field(default_factory=list)  # Origins is the new replacement for sources
    # Use of `licenses` is discouraged, they should be captured in origins.
    licenses: list[License] = field(default_factory=list)
    unit: str | None = None
    short_unit: str | None = None
    # We keep display for the time being as the "less powerful sibling" of grapherConfig below
    display: dict[str, Any] | None = None
    additional_info: dict[str, Any] | None = None  # Only used for internal bookkeeping

    # How much processing did we do to this data?
    processing_level: PROCESSING_LEVELS | None = None

    presentation: VariablePresentationMeta | None = None

    # A short summary of what was done to process this indicator
    description_processing: str | None = None

    # This one is the license that we give the data. Normally it will be empty and then it will
    # be our usual license (CC-BY) but in cases where special restriction apply this is where
    # we would capture this.
    license: License | None = None

    # The type of the variable, automatically inferred from the data if empty
    type: VARIABLE_TYPE | None = None

    # List of categories for ordinal type indicators
    sort: list[str] = field(default_factory=list)

    # Dimensions
    # Dictionary of dimensions
    dimensions: dict[str, Any] | None = None
    # Original short name and title of the indicator before flattening
    original_short_name: str | None = None
    # TODO: it's possible that we might not need `original_title` at all
    original_title: str | None = None

    def __post_init__(self):
        # A markdown string is not a list of bullets; make that unrepresentable rather than
        # something each write path has to notice. See `Markdown`.
        if isinstance(self.description_key, str):
            self.description_key = Markdown(self.description_key)

    @property
    def schema_version(self) -> int:
        """Schema version is used to easily understand everywhere what metadata standard was used
        for authoring this variable metadata. Defaults to 1 for our legacy variables. "Modern" variables
        that fill in the presentation key and use origins should record 2 here.
        """
        if self.origins or self.presentation:
            return 2
        else:
            return 1

    def _repr_html_(self):
        # Render a nice display of the table metadata
        record = self.to_dict()
        return """
             <h2 style="margin-bottom: 0em"><pre>{}</pre></h2>
             <p style="font-variant: small-caps; font-family: sans-serif; font-size: 1.5em; color: grey; margin-top: -0.2em; margin-bottom: 0.2em">variable meta</p>
             {}
        """.format(getattr(self, "_name", None), to_html(record))

    def render(self, dim_dict: dict[str, Any], remove_dods: bool = False) -> "VariableMeta":
        """Render Jinja in all fields of VariableMeta. Return a new VariableMeta object.

        :param dim_dict: dictionary of dimensions to render
        :param remove_dods: remove references to details on demand from a text

        Usage:
            from owid.catalog import Dataset
            from etl import paths

            ds = Dataset(paths.DATA_DIR / "garden/emissions/2025-02-12/ceds_air_pollutants")
            tb = ds['ceds_air_pollutants']
            tb.emissions.m.render({'pollutant': 'CO', 'sector': 'Transport'})
        """
        meta = jinja._expand_jinja(self.copy(), dim_dict, remove_dods=remove_dods)

        meta = update_variable_metadata(meta)

        return meta

    def copy(self, deep: bool = True) -> Self:
        m = super().copy(deep)
        m._name = getattr(self, "_name", None)  # ty: ignore
        return m  # ty: ignore


@pruned_json
@dataclass(eq=False)
class ChangelogEntry(MetaBase):
    """One release of a dataset in its changelog: the date of the release and what it changed.

    Each change is a markdown bullet; a change spanning several lines keeps its extra lines (e.g. a nested list)
    under its own bullet when rendered.
    """

    date: str
    changes: list[str]


def _is_iso_date(text: str) -> bool:
    # The round trip also rejects the other forms `fromisoformat` accepts, like `20260910`.
    try:
        return dt.date.fromisoformat(text).isoformat() == text
    except ValueError:
        return False


def parse_changelog(value: Any) -> list[ChangelogEntry]:
    """Normalize a changelog to a list of `ChangelogEntry`, whatever it was read from.

    A `.meta.yml` gives mappings (dynamic_yaml proxies, not plain dicts), with unquoted dates parsed by YAML as
    `datetime.date`; a saved `index.json` gives dicts with string dates. Dates are stored as `YYYY-MM-DD` strings,
    and anything else fails here, at the step that sets it, rather than in whatever renders it later.
    """
    if value is None:
        return []
    if not isinstance(value, Sequence) or isinstance(value, str):
        raise TypeError(f"Dataset changelog must be a list of entries, got {type(value).__name__}.")
    entries = []
    for entry in value:
        if isinstance(entry, ChangelogEntry):
            entry = entry.to_dict()
        if not isinstance(entry, Mapping):
            raise TypeError(f"Changelog entry must be a mapping with `date` and `changes`, got {entry!r}.")
        unknown = set(entry) - {"date", "changes"}
        if unknown:
            raise ValueError(f"Changelog entry has unknown fields {sorted(unknown)}: {entry!r}.")
        date = entry.get("date")
        if isinstance(date, dt.datetime):
            date = date.date()
        if isinstance(date, dt.date):
            date = date.isoformat()
        if not isinstance(date, str) or not _is_iso_date(date):
            raise ValueError(f"Changelog entry date must be a YYYY-MM-DD date, got {date!r}.")
        changes = entry.get("changes")
        if (
            not isinstance(changes, Sequence)
            or isinstance(changes, str)
            or not changes
            or not all(isinstance(c, str) and c.strip() for c in changes)
        ):
            raise ValueError(f"Changelog entry {date} must list its changes as non-empty strings.")
        entries.append(ChangelogEntry(date=date, changes=[c.strip() for c in changes]))
    return entries


@pruned_json
@dataclass(eq=False)
class DatasetMeta(MetaBase):
    """
    The metadata for this entire dataset kept in JSON (e.g. mydataset/index.json).

    The number of fields is limited, but should handle everything that we get from
    Snapshot. There is a lot more opportunity to store more metadata at the table and
    the variable level.
    """

    channel: str | None = None
    namespace: str | None = None
    # NOTE: short_name should be underscore and validate in setter, however this
    # is nontrivial to do with `dataclass_json` (see https://github.com/lidatong/dataclasses-json/issues/176)
    short_name: str | None = None
    title: str | None = None
    description: str | None = None
    licenses: list[License] = field(default_factory=list)
    is_public: bool = True
    additional_info: dict[str, Any] | None = None
    version: str | None = None
    # update period in days
    update_period_days: int | None = None
    # prohibit redistribution (disable chart download)
    non_redistributable: bool = False
    # opt this dataset into a public dataset page on ourworldindata.org/datasets/
    # (set via `dataset: dataset_page: true` in the step's .meta.yml)
    dataset_page: bool = False
    # OWID team members who maintain this dataset; first entry is the accountable owner
    owners: list[str] = field(default_factory=list)
    # what each release of the dataset changed, for its users (rendered in the README and on the catalog page)
    changelog: list[ChangelogEntry] = field(default_factory=list)

    # an md5 checksum of the ingredients used to make this dataset
    source_checksum: str | None = None

    def __setattr__(self, name: str, value: Any) -> None:
        # `.meta.yml` fields are applied with a plain `setattr`, so normalize the changelog on every assignment
        if name == "changelog":
            value = parse_changelog(value)
        super().__setattr__(name, value)

    def _params_yaml(self) -> dict:
        """Parameters passed to YAML for dynamic interpolation."""
        params = {}
        if self.version and self.version != "latest":
            params["YEAR"] = pd.to_datetime(self.version).year
        return params

    def update_from_yaml(self, path: Path | str) -> None:
        """The main reason for wanting to do this is to manually override what goes into Grapher before an export."""
        from owid.catalog.core import utils

        annot = utils.dynamic_yaml_load(path, self._params_yaml())

        for k, v in annot.get("dataset", {}).items():
            setattr(self, k, v)

    @property
    def uri(self) -> str:
        """Return unique URI for this dataset if"""
        assert self.channel, "DatasetMeta.channel is not set"
        assert self.namespace, "DatasetMeta.namespace is not set"
        assert self.version, "DatasetMeta.version is not set"
        assert self.short_name, "DatasetMeta.short_name is not set"
        return f"{self.channel}/{self.namespace}/{self.version}/{self.short_name}"


class TableDimension(TypedDict):
    name: Required[str]
    slug: Required[str]
    description: NotRequired[str | None]


@pruned_json
@dataclass(eq=False)
class TableMeta(MetaBase):
    # data about this table
    short_name: str | None = None
    title: str | None = None
    description: str | None = None

    # a reference back to the dataset
    dataset: DatasetMeta | None = field(compare=False, default=None)
    primary_key: list[str] = field(default_factory=list)

    # table dimensions
    dimensions: list[TableDimension] | None = None

    @property
    def checked_name(self) -> str:
        if not self.short_name:
            raise Exception("table has no short_name")

        return self.short_name

    def _repr_html_(self):
        # Render a nice display of the table metadata
        record = self.to_dict()
        short_name = record.pop("short_name")
        return f"""
             <h2 style="margin-bottom: 0em"><pre>{short_name}</pre></h2>
             <p style="font-variant: small-caps; font-family: sans-serif; font-size: 1.5em; color: grey; margin-top: -0.2em; margin-bottom: 0.2em">table meta</p>
             {to_html(record)}
        """

    @property
    def uri(self) -> str:
        """Return unique URI for this table."""
        assert self.dataset, "TableMeta.dataset is not set"
        assert self.short_name, "TableMeta.short_name is not set"
        dataset_uri = self.dataset.uri.rstrip("/")
        return f"{dataset_uri}/{self.short_name}"


def to_html(record: Any) -> str | None:
    if isinstance(record, dict):
        rows = []
        for k, v in record.items():
            if not v:
                continue
            v_str = to_html(v)
            rows.append(
                f"""<tr><th style="text-align: right; font-family: sans-serif; vertical-align: top; padding: 0.2em 1em;"><strong>{k}</strong></th><td style="text-align: left; padding: 0.2em 1em;">{v_str}</td></tr>"""
            )
        return '<table style="margin: 0em"><tbody>{}</tbody></table>'.format("".join(rows))

    elif isinstance(record, list):
        record = list(filter(None, record))
        if not record:
            return None

        rows = []
        for item in record:
            rows.append(f"<li>{to_html(item)}</li>")
        return '<ul style="text-align: left; margin-top: 0em; margin-bottom: 0em">{}</ul>'.format("".join(rows))

    else:
        return mistune.html(str(record))  # ty: ignore


def is_year_or_date(s: str) -> bool:
    """Matches dates in "yyyy-mm-dd" format or years in "yyyy" format."""
    date_pattern = r"^\d{4}-\d{2}-\d{2}$"
    year_pattern = r"^\d{4}$"

    if re.match(date_pattern, s) or re.match(year_pattern, s):
        return True
    else:
        return False


def _deepcopy_dataclass(dc: Any) -> Any:
    """Create a deep copy of a dataclass. This is much faster than running copy.deepcopy."""
    dc = dataclasses.replace(dc)
    for k, v in dc.__dict__.items():
        if is_dataclass(v):
            setattr(dc, k, _deepcopy_dataclass(v))
        elif isinstance(v, list):
            lis = [_deepcopy_dataclass(x) if is_dataclass(x) else x for x in v]
            # make sure to preserve the type of the list if we subclass it
            if type(v) != list:  # noqa
                lis = type(v)(lis)
            setattr(dc, k, lis)
        elif isinstance(v, dict):
            setattr(dc, k, {x: _deepcopy_dataclass(y) if is_dataclass(y) else y for x, y in v.items()})
        else:
            pass
    return dc


def update_variable_metadata(meta: VariableMeta) -> VariableMeta:
    """Post-process variable metadata and fix issues before rendering or exporting to grapher.
    Things like converting strings to numbers, removing empty fields, post-processing jinja
    rendering, etc.
    """
    # Grapher uses units from field `display` instead of fields `unit` and `short_unit`
    # before we fix grapher data model, copy them to `display`.
    meta.display = meta.display or {}

    # Copy unit and short_unit to display if they exist
    if meta.short_unit:
        meta.display.setdefault("shortUnit", meta.short_unit)
    if meta.unit:
        meta.display.setdefault("unit", meta.unit)

    # Convert display fields from string to int/None after Jinja expansion.
    # Jinja renders inside string values, so numeric display fields may arrive
    # as strings (e.g. "2") or empty strings (when a Jinja conditional evaluates
    # to nothing).  Empty strings are removed so they don't override other settings.
    if meta.display:
        for key in ("numDecimalPlaces", "numSignificantFigures"):
            val = meta.display.get(key)
            if isinstance(val, str):
                if val.strip():
                    meta.display[key] = int(val)
                else:
                    del meta.display[key]
        # Also clean up roundingMode if it's an empty string
        if isinstance(meta.display.get("roundingMode"), str) and not meta.display["roundingMode"].strip():
            del meta.display["roundingMode"]

    # description_key authored as a list of bullet points (Jinja in items has
    # been rendered by now) is converted to a markdown string, and pruned when
    # empty.
    if meta.description_key:
        if isinstance(meta.description_key, list):
            validate_description_key_list(meta.description_key, context=getattr(meta, "_name", None) or meta.title)
            meta.description_key = description_key_to_string(meta.description_key)
        elif not meta.description_key.strip():
            meta.description_key = None
        else:
            meta.description_key = Markdown(meta.description_key)

    # Drop annotations whose text rendered empty, e.g. with a Jinja condition on dimensions.
    meta.annotations = [annotation for annotation in meta.annotations if annotation.text.strip()]

    # Convert from string to proper type when it comes from YAML
    grapher_config = getattr(getattr(meta, "presentation", None), "grapher_config", {}) or {}
    color_scale = grapher_config.get("map", {}).get("colorScale", {})

    # Convert strings to lists when needed
    gconf = getattr(meta.presentation, "grapher_config", None)
    if gconf:
        try:
            color_scale = gconf["map"]["colorScale"]
            if isinstance(color_scale["customNumericValues"], str):
                color_scale["customNumericValues"] = parse_numeric_list(color_scale["customNumericValues"])
        except KeyError:
            pass

    # Prune faqs with empty fragment_id
    if meta.presentation and meta.presentation.faqs:
        faqs: list[FaqLink] = []
        for faq in meta.presentation.faqs:
            if not faq.fragment_id.strip():
                continue
            else:
                faqs.append(faq)
        meta.presentation.faqs = faqs

    return meta
