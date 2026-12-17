"""Find charts whose own text names a price base year their indicator no longer has.

    .venv/bin/python .claude/skills/check-metadata-style/scripts/chart_price_base.py <ns>/<version>/<name> --staging <branch>

A chart that pins its own title, subtitle or note keeps it when a new version of the data changes the base year, so it
goes on saying "constant 2023 US$" over data in constant 2024 US$. This reads the text of every chart on any version of
the dataset from the branch's staging server, drafts included, and compares the base years it names with those in the
unit, title and description of the same indicators in the built grapher dataset. A text that also names the right year
isn't flagged: the other year belongs to another indicator of the chart.
"""

from __future__ import annotations

import argparse
import re
import sys

# "constant 2023 US$", "in 2021 international-$", "2017 prices".
PRICE_BASE = re.compile(
    r"\b(?:constant|in|at)\s+((?:19|20)\d\d)\s+"
    r"(?:US\$|US dollars|international[- ]\$|int\.?-?\$|dollars|euros|prices|PPPs?)"
    r"|\b((?:19|20)\d\d)\s+(?:prices|PPPs?|US\$|international[- ]\$)",
    re.I,
)
QUERY = """
SELECT DISTINCT c.id, cc.slug, c.published, v.catalogPath path,
    JSON_UNQUOTE(JSON_EXTRACT(cc.config, '$.title')) title,
    JSON_UNQUOTE(JSON_EXTRACT(cc.config, '$.subtitle')) subtitle,
    JSON_UNQUOTE(JSON_EXTRACT(cc.config, '$.note')) note
FROM charts c JOIN chart_configs cc ON cc.id = c.configId JOIN chart_dimensions cd ON cd.chartId = c.id
JOIN variables v ON v.id = cd.variableId WHERE v.catalogPath LIKE %(path)s ORDER BY c.id
"""


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("step", help="<namespace>/<version>/<short_name> of the built grapher dataset")
    parser.add_argument("--staging", required=True, metavar="BRANCH", help="the branch whose chart configs to read")
    args = parser.parse_args()

    from etl.config import OWIDEnv

    namespace, version, name = args.step.removeprefix("data://").strip("/").split("/")[-3:]
    texts = indicator_texts(namespace, version, name)
    if texts is None:
        sys.exit(f"grapher/{namespace}/{version}/{name} isn't built: build it first.")
    # `_` is a wildcard in LIKE.
    path = f"grapher/{namespace}/%/{name}/%".replace("_", "\\_")
    charts = OWIDEnv.from_staging(args.staging).read_sql(QUERY, params={"path": path})
    print(render(charts.to_dict("records"), texts))


def indicator_texts(namespace: str, version: str, name: str) -> dict[str, str] | None:
    """{`<table>#<column>`: unit, short unit, title and description_short}, or None when the dataset isn't built."""
    from owid.catalog import Dataset

    from etl.paths import DATA_DIR

    path = DATA_DIR / "grapher" / namespace / version / name
    if not (path / "index.json").exists():
        return None
    ds, texts = Dataset(path), {}
    for table in ds.table_names:
        tb = ds.read(table, reset_index=False, load_data=False)
        for column in tb.columns:
            meta = tb[column].metadata
            fields = (meta.unit, meta.short_unit, meta.title, meta.description_short)
            texts[f"{table}#{column}"] = " | ".join(str(f) for f in fields if f)
    return texts


def base_years(text: str) -> set[str]:
    return {a or b for a, b in PRICE_BASE.findall(text or "")}


def findings(charts: list[dict], texts: dict[str, str]) -> list[str]:
    """One line per chart and indicator whose base years don't meet. `charts` has a row per chart and indicator."""
    found = []
    for chart in charts:
        key = str(chart["path"]).rsplit("/", 1)[-1]
        said = base_years(" ".join(str(chart[f]) for f in ("title", "subtitle", "note") if isinstance(chart[f], str)))
        base = base_years(texts.get(key, ""))
        if said and base and not said & base:
            draft = "" if chart["published"] else ", draft"
            found.append(
                f"- {chart['slug']} (id {chart['id']}{draft}) says {', '.join(sorted(said))}; `{key}` is in "
                f"{', '.join(sorted(base))}"
            )
    return list(dict.fromkeys(found))


def render(charts: list[dict], texts: dict[str, str]) -> str:
    found = findings(charts, texts)
    n = len({chart["id"] for chart in charts})
    head = f"PRICE BASE: {len(found)} mismatch(es) in the text of {n} chart(s)"
    return "\n".join([head, *found])


if __name__ == "__main__":
    main()
