"""Collect a dataset's user-facing text as readers see it, and run the mechanical passes on it.

    .venv/bin/python .claude/skills/check-metadata-style/scripts/rendered_texts.py <step>

`<step>` is the grapher step in any of these forms: `etl/steps/data/grapher/<ns>/<version>/<name>`,
`data://grapher/<ns>/<version>/<name>` or `grapher/<ns>/<version>/<name>`. It reads the built dataset, so the text is
resolved (Jinja rendered, garden text inherited), and prints four blocks:

- `WHITESPACE ISSUES`: double spaces, leading or trailing whitespace, a newline in a one-line field, and two markdown
  paragraphs merged into one by a single line break (step 4);
- `MONEY INDICATORS`: the indicators measured in a currency, for the currency rules of HARMONIZED_FAUST.md (step 5b);
- `CAN GO STALE`: the sentences that name a country, a year or a figure, which the next release can make false without
  anyone noticing (step 5c);
- `STRINGS`: every text for the style audit (step 5).

Each distinct text is printed once, with how many indicators carry it: a shared definition repeats on every indicator.
"""

from __future__ import annotations

import argparse
import datetime
import json
import re
import sys

from babel.core import get_global
from babel.numbers import get_territory_currencies
from markdown_it import MarkdownIt

MARKDOWN = MarkdownIt("commonmark").enable("table")
# Our own prose: what can quote a country, a year or a value as an example.
PROSE_FIELDS = (
    "title",
    "description_short",
    "description_key",
    "description_processing",
    "presentation.title_public",
    "presentation.grapher_config",
)
# A year, or a number with a unit or a thousands separator or decimals; a bare "5" in "under 5" names an indicator.
FIGURE = re.compile(
    r"\b(?:1[89]|20)\d\d\b|(?<![\w.])\$?\d{1,3}(?:,\d{3})+(?:\.\d+)?|(?<![\w.,])\$\d+(?:\.\d+)?|"
    r"(?<![\w.,])\d+(?:\.\d+)?\s?(?:%|percent\b|million\b|billion\b|trillion\b)"
)
MONEY = re.compile(r"\$|€|£|¥|currency|dollar|euro|pound|yen|yuan|rupee|peso", re.I)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("step", help="the grapher step, as a path, a data:// URI or grapher/<ns>/<version>/<name>")
    args = parser.parse_args()

    from owid.catalog import Dataset

    from etl.paths import DATA_DIR

    step = args.step.removeprefix("data://").removeprefix("data-private://").removeprefix("etl/steps/data/").strip("/")
    if not (DATA_DIR / step / "index.json").exists():
        sys.exit(f"{step} isn't built: build it first, or use the fallback in SKILL.md (step 3).")
    ds = Dataset(DATA_DIR / step)
    rows = []
    for table in ds.table_names:
        tb = ds[table]
        rows += [{"table": table, "variable": c, "fields": f} for c in tb.columns if (f := fields_of(tb[c].metadata))]
    print(report(rows, country_names()))


def fields_of(meta) -> dict[str, str]:
    """The user-facing text of one indicator, by field; empty fields left out."""
    fields = {
        "title": meta.title,
        "unit": meta.unit,  # unit fields: harmonized-FAUST pass only
        "short_unit": meta.short_unit,
        "description_short": meta.description_short,
        "description_processing": meta.description_processing,  # whitespace pass only
    }
    key = meta.description_key or []
    # A free-form markdown string, or the legacy list of bullets.
    for i, text in enumerate([key] if isinstance(key, str) else key):
        fields[f"description_key[{i}]"] = text
    display = meta.display or {}
    fields["display.name"] = display.get("name")
    # Grapher shows these two over unit and short_unit.
    fields["display.unit"], fields["display.shortUnit"] = display.get("unit"), display.get("shortUnit")
    if meta.presentation is not None:
        for name in ("title_public", "title_variant", "attribution", "attribution_short"):
            fields[f"presentation.{name}"] = getattr(meta.presentation, name)
        config = meta.presentation.grapher_config or {}
        for name in ("title", "subtitle", "note"):
            fields[f"presentation.grapher_config.{name}"] = config.get(name)
    # The chart footer resolves presentation.attribution > origin.attribution > origin.producer (year), so the visible
    # credit usually comes from the origin.
    for i, origin in enumerate(meta.origins or []):
        for name in ("attribution", "producer", "description"):
            fields[f"origins[{i}].{name}"] = getattr(origin, name)
    return {name: text for name, text in fields.items() if text}


def distinct_texts(rows: list[dict]) -> dict[tuple[str, str], list[str]]:
    """{(field, text): the indicators that carry it}."""
    texts: dict[tuple[str, str], list[str]] = {}
    for row in rows:
        for field, text in row["fields"].items():
            if isinstance(text, str):
                where = f"{row['table']}.{row['variable']}"
                texts.setdefault((re.sub(r"\[\d+\]", "[]", field), text), []).append(where)
    return texts


def has_whitespace_issue(field: str, text: str) -> bool:
    """A whitespace artifact left by a template. Paragraph breaks are fine in the fields written as several paragraphs."""
    markdown = field.startswith("description_key") or field == "description_processing"
    one_line = not (markdown or field.endswith(".description"))
    return "  " in text or text != text.strip() or (one_line and "\n" in text) or (markdown and merged_paragraphs(text))


def merged_paragraphs(text: str) -> bool:
    """Whether a paragraph holds a single line break, which renders two paragraphs as one. It comes from a conditional
    closed with `<%- endif %>` before a paragraph, or from a line break written in the text. Parsing the markdown leaves
    alone the line breaks that start a list item, table row, heading, quote or code block."""
    return any(
        token.type == "inline" and any(child.type == "softbreak" for child in token.children or [])
        for token in MARKDOWN.parse(text)
    )


def currency_codes() -> re.Pattern:
    """ISO 4217 codes that are legal tender somewhere today (case-sensitive). Withdrawn codes are left out because some
    collide with acronyms in units (SDP, the old Sudanese pound, vs surplus domestic product)."""
    today = datetime.date.today()
    codes = {c for t in get_global("territory_currencies") for c in get_territory_currencies(t, today)} | {"LCU"}
    return re.compile(r"\b(?:" + "|".join(sorted(codes)) + r")\b")


def shown_units(fields: dict[str, str]) -> tuple[str, str]:
    """The unit and short unit Grapher shows: `display` overrides the indicator's own."""
    unit = fields.get("display.unit") or fields.get("unit", "")
    return unit, fields.get("display.shortUnit") or fields.get("short_unit", "")


def sentences_that_can_go_stale(texts: list[tuple[str, str]], countries: list[str]) -> list[tuple[str, str, list[str]]]:
    """(field, sentence, what it names) for each distinct sentence of our prose with a country, a year or a figure. The
    producer's own text is left out, and so are links, whose addresses are full of digits."""
    names = re.compile(r"\b(?:" + "|".join(re.escape(c) for c in sorted(countries, key=len, reverse=True)) + r")\b")
    found: dict[str, tuple[str, str, list[str]]] = {}
    for field, text in texts:
        if not field.startswith(PROSE_FIELDS):
            continue
        plain = re.sub(r"\]\([^)]*\)|https?://\S+", "", text)
        for sentence in re.split(r"(?<=[.!?])\s+|\n+", plain):
            named = [*names.findall(sentence)] if countries else []
            named += FIGURE.findall(sentence)
            if named:
                found.setdefault(sentence, (field, " ".join(sentence.split()), list(dict.fromkeys(named))))
    return list(found.values())


def country_names() -> list[str]:
    """The countries of the regions dataset, or none when it isn't built."""
    from owid.catalog import Dataset

    from etl.paths import DATA_DIR

    built = sorted(p for p in (DATA_DIR / "garden/regions").glob("*/regions") if (p / "index.json").exists())
    if not built:
        return []
    tb = Dataset(built[-1]).read("regions", safe_types=False)
    return sorted(tb.loc[tb["region_type"] == "country", "name"].astype(str))


def report(rows: list[dict], countries: list[str] | None = None) -> str:
    texts = distinct_texts(rows)
    issues = [(field, text, where) for (field, text), where in texts.items() if has_whitespace_issue(field, text)]
    lines = [f"WHITESPACE ISSUES: {len(issues)} distinct texts"]
    lines += [f"  {field} ({len(where)} indicator(s), e.g. {where[0]}): {text!r}" for field, text, where in issues]

    codes = currency_codes()
    money = [r for r in rows if any(MONEY.search(u) or codes.search(u) for u in shown_units(r["fields"]))]
    lines += ["---", f"MONEY INDICATORS: {len(money)}"]
    for row in money:
        unit, short = shown_units(row["fields"])
        own = (row["fields"].get("unit", ""), row["fields"].get("short_unit", ""))
        note = "" if (unit, short) == own else f"  (display overrides unit={own[0]!r} short_unit={own[1]!r})"
        lines.append(f"  {row['table']}.{row['variable']}: unit={unit!r} short_unit={short!r}{note}")

    stale = sentences_that_can_go_stale(list(texts), countries or [])
    lines += ["---", f"CAN GO STALE: {len(stale)} distinct sentences"]
    if countries == []:
        lines.append("  Countries not checked: the regions dataset isn't built here.")
    lines += [f"  {field} [{', '.join(named)}]: {sentence}" for field, sentence, named in stale]

    strings = [
        {"field": field, "text": text, "indicators": len(where), "e.g.": where[:3]}
        for (field, text), where in texts.items()
    ]
    lines += ["---", f"STRINGS: {len(strings)} distinct texts in {len(rows)} indicators"]
    lines.append(json.dumps(strings, indent=1, ensure_ascii=False))
    return "\n".join(lines)


if __name__ == "__main__":
    main()
