"""Find every OWID surface that references a chart, indicator, MDIM, or explorer.

READ-ONLY, pure SQL — works with read-only credentials (no ADMIN_API_KEY needed).

One question, one answer, for any grapher object: *what would break, go stale, or
need editing if this changed or went away?* Each finding carries a `kind` that says
how the surface holds the object, which is what decides whether a fix is needed:

  render  the surface resolves the object and draws it (a chart on an indicator, an
          MDIM view, an explorer view). Changing the object changes what readers see.
  embed   the surface embeds it by id/slug and renders its config directly (article
          chart blocks, data insights, static viz, explorers). Swap these by hand: with
          a redirect to an MDIM, an article block switches to the target unreviewed, and
          a surface that holds the object by id keeps the old one. A narrative chart counts only when its parent is an MDIM
          view — one parented to a chart carries a copy of the config and so is a
          `link`.
  link    a hyperlink. A redirect covers it; the href is still worth updating.

Subjects (at least one; they can be combined):
    --chart-ids 123,456        --chart-slugs a,b,c
    --variable-ids 1,2         --dataset-id 6789
    --mdim <slug|catalogPath>  --explorer <slug>
    --image-filenames a.png,b.png   (an image in the admin library, e.g. a static viz being replaced)

Chart subjects are expanded to every old slug that still reaches them
(`chart_slug_redirects`), because references written before a rename point at the
old slug and are otherwise missed.

`--transitive` adds a second hop for INDICATOR subjects only: after finding the charts
that render an indicator, also find the articles that reference those charts. Off by
default — it multiplies the sweep on widely-charted datasets. It does nothing for a
`--mdim` or `--explorer` subject: an MDIM's own references are all direct, and the
indirect hop from its views' indicators is `--variable-ids`/`--dataset-id` work.

`--text-mentions [TERMS]`, for indicator subjects too, lists the documents that write about the topic
and link none of the objects found: a figure typed in a sentence, or a static image, leaves no
reference to follow. It searches the topic names of the charts found, plus any comma-separated TERMS
(the dataset's usual name in prose, an abbreviation), and ranks documents by the sentences that hold
a term and a digit. They are candidates to read, not references: they go in their own file
(`--mentions-json`) and section of the report, never among the findings.

Usage:
    ENV_FILE=<creds> DATA_API_ENV=production .venv/bin/python \
        .claude/skills/find-chart-references/scripts/find_references.py \
        --chart-slugs life-expectancy --json out.json

Without production DB credentials, `--datasette` reads production from the internal Datasette
instead (Tailscale only): published charts only, a few days behind, and without the surfaces
in `DatasetteEnv.MISSING_TABLES`, which the run reports as coverage gaps.
"""

import argparse
import csv
import json
import numbers
import re
from collections import defaultdict
from pathlib import Path
from urllib.parse import parse_qs, quote, urlencode, urlsplit

import pandas as pd

from etl.analytics.datasette import read_owid_datasette
from etl.config import OWID_ENV

RENDER, EMBED, LINK = "render", "embed", "link"
TAILSCALE_SUFFIX_RE = re.compile(r"\.tail[0-9a-z]+\.ts\.net")
GOOGLE_REDIRECT_RE = re.compile(r"^https?://(?:www\.)?google\.[a-z.]+/url\?", re.IGNORECASE)


def url_pathname(target: str | None) -> str:
    """Pathname of a URL, with a trailing slash normalized away.

    A URL may be a bare path, a path carrying a query and/or fragment, or absolute, and only its
    PATHNAME says which page it points at. One that merely mentions another page inside its query
    — `/article?next=/explorers/foo` — does not navigate there, so substring-matching the raw
    string reports an unrelated page as a reference to that page.

    Used for BOTH a site redirect's target and a gdoc's raw link target, because the consequence
    is the same in both: a spurious match becomes a RED row, and a RED row blocks a preflight.

    It lives in this module, which imports no siblings by design (it is loaded by path, not as a
    package), because the sweep and the redirect preflights must apply this rule IDENTICALLY:
    the sweep decides whether to raise the finding and a preflight decides whether to block on
    it. Two copies drifted once already, so consumers import this one.
    """
    path = urlsplit((target or "").strip()).path
    return path.rstrip("/") or path


# Every raw-URL sweep adds this to its SQL prefilter. A wrapper can percent-encode the
# nested URL's slashes, in which case a `LIKE '%/grapher/<slug>%'` prefilter drops the row
# before `unwrap_redirect` ever sees it — so wrapper rows are always candidates and the
# path is decided in Python. Cheap: production holds four such rows in total.
WRAPPER_LIKE = "%google.%/url?%"

# Frozen snapshots of the site. A link into one keeps rendering whatever it captured, so it
# is never part of a blast radius — every raw-URL sweep has to drop it, or an archived copy
# of a page is reported as a live reference somebody has to migrate.
ARCHIVE_HOST = "archive.ourworldindata.org"

# Surfaces this run could NOT sweep, and subjects that did not resolve. An empty result for
# any of these means UNKNOWN, not "nothing references it", so they must survive past stdout:
# they go into the `--markdown` report's "Not searched" section, and `--gaps-json` hands them
# to whatever wraps this script (audit_references.py lists them under "What this sweep didn't cover").
# Otherwise a truncated sweep reads as a complete audit.
COVERAGE_GAPS: list[str] = []


def gap(message: str) -> None:
    """Record a coverage gap and say so on stdout."""
    COVERAGE_GAPS.append(message)
    print(f"  COVERAGE GAP: {message}")


class DatasetteEnv:
    """Stands in for `OWID_ENV` under `--datasette`: the same queries, read from the internal Datasette.

    For someone without production DB credentials, who still has Tailscale. The copy holds published
    charts only and lags production by a few days, and it lacks a few tables (`MISSING_TABLES`):
    the sweeps reading those come back empty and record a coverage gap rather than failing the run.
    """

    name = "production, via the internal Datasette"
    site = "https://ourworldindata.org"
    admin_site = "https://admin.owid.io/admin"
    MISSING_TABLES = {"static_viz", "featured_metrics", "multi_dim_redirects"}
    MAX_LIST_CHARS = 2000
    MISSING_TABLE_RE = re.compile(r"\b(?:FROM|JOIN)\s+(" + "|".join(sorted(MISSING_TABLES)) + r")\b", re.IGNORECASE)

    def __init__(self):
        self._gapped: set[str] = set()

    @staticmethod
    def _literal(value) -> str:
        if isinstance(value, (list, tuple, set)):
            return "(" + ", ".join(DatasetteEnv._literal(v) for v in value) + ")"
        if value is None:
            return "NULL"
        if isinstance(value, bool):
            return "TRUE" if value else "FALSE"
        # `numbers.Real` also covers the numpy integers and floats a value read back from a frame can be.
        if isinstance(value, numbers.Real):
            return str(value)
        return "'" + str(value).replace("'", "''") + "'"

    def read_sql(self, sql: str, params: dict | None = None) -> pd.DataFrame:
        missing = self.MISSING_TABLE_RE.search(sql)
        if missing:
            table = missing.group(1)
            if table not in self._gapped:
                self._gapped.add(table)
                gap(f"`{table}` is not in the internal Datasette, so the surfaces read from it were not searched "
                    "(rerun with production DB credentials to cover them)")  # fmt: skip
            return pd.DataFrame()
        # The copy names the live-state column `isPublished`; MySQL's `charts` calls it `published`. Renamed before the
        # params go in, so a value can't be rewritten.
        sql = re.sub(r"\bc\.published\b", "c.isPublished", sql)
        # The driver fills `%(name)s` placeholders only when params are given (so a bare `%` then stays literal); same here.
        if not params:
            return read_owid_datasette(sql)
        # The SQL travels in a GET URL, which the server refuses past ~8 KB (HTTP 414), so a long list (an indicator's
        # hundreds of charts) is sent in chunks. Only the longest list is split: a row can then match in two chunks only
        # where a query ORs two uses of it, and the one such query's caller keys its rows by id. Order holds per chunk.
        key = max(params, key=lambda k: len(self._literal(params[k])))
        values = params[key]
        if isinstance(values, (list, tuple, set)) and len(self._literal(values)) > self.MAX_LIST_CHARS:
            chunks, chunk = [], []
            for value in sorted(values) if isinstance(values, set) else values:
                if chunk and len(self._literal([*chunk, value])) > self.MAX_LIST_CHARS:
                    chunks.append(chunk)
                    chunk = []
                chunk.append(value)
            chunks.append(chunk)
            return pd.concat([self.read_sql(sql, {**params, key: tuple(c)}) for c in chunks], ignore_index=True)
        return read_owid_datasette(sql % {k: self._literal(v) for k, v in params.items()})


# Tags that name no topic, so their words would match any article.
GENERIC_TAGS = {"Unlisted", "Uncategorized", "Other"}

COLUMNS = [
    "subject_type", "subject", "subject_label", "subject_id", "surface", "kind",
    "where", "where_path", "surface_id", "config_id", "context",
    "query_string", "text", "published", "preview_url", "admin_url",
]  # fmt: skip


def chart_slug(value) -> str | None:
    """A `chart_configs.slug` value, or None when the chart has none.

    A NULL slug comes back as NaN, not None, once the column also holds strings — and NaN is
    truthy, so `r["slug"] or ...` lets it through as a float `where` that breaks sorting.
    """
    return value if isinstance(value, str) and value else None


def gdoc_path(r: dict) -> str:
    """Public path of a posts_gdocs row: data insights live under /data-insights/, the rest at the root.

    A data insight that only links a chart (rather than holding it in its `grapher-url`) reaches
    the report through the article sweeps, and `/<slug>` 404s for it.
    """
    slug = r["post_slug"]
    return f"/data-insights/{slug}" if r.get("post_type") == "data-insight" else f"/{slug}"


def rec(subject_type, subject, subject_id, surface, kind, where, where_path="", *,
        surface_id=None, config_id=None, context="", query_string="", text="",
        published=True) -> dict:  # fmt: skip
    """One reference.

    `surface_id` and `config_id` are the handles a caller needs to go further without
    re-deriving the joins: `surface_id` identifies the surface object (chart id,
    multi_dim_x_chart_configs.id, narrative chart id, explorer slug), and `config_id`
    is its `chart_configs.id` where one exists — enough to fetch the rendered config
    and inspect it (time pins, entity selections, FAUST text).
    """
    return {
        "subject_type": subject_type,
        "subject": subject,
        "subject_label": str(subject),
        "subject_id": subject_id,
        "surface": surface,
        "kind": kind,
        "where": where,
        "where_path": where_path,
        "surface_id": surface_id,
        "config_id": config_id,
        "context": context,
        "query_string": query_string or "",
        "text": text or "",
        "published": bool(published),
        "preview_url": "",
        "admin_url": "",
    }


# ----- Subject resolution ---------------------------------------------------------


def resolve_chart_subjects(chart_ids: list[int], chart_slugs: list[str]) -> dict[str, dict]:
    """Return {slug (current or old) -> {"id", "slug"}} for the requested charts."""
    if not chart_ids and not chart_slugs:
        return {}
    where, params = [], {}
    if chart_ids:
        where.append("c.id IN %(ids)s")
        params["ids"] = tuple(chart_ids)
    if chart_slugs:
        where.append("cc.slug IN %(slugs)s")
        # A requested slug can itself be an old one that still reaches the chart — that is
        # exactly the URL someone pastes when auditing. Resolving aliases here rather than
        # only expanding them afterwards is what makes a sole old-slug subject work: the
        # expansion below runs off the charts this query found, so without it nothing
        # resolves and the live URL is reported as unresolved and never swept.
        where.append("c.id IN (SELECT chart_id FROM chart_slug_redirects WHERE slug IN %(slugs)s)")
        params["slugs"] = tuple(chart_slugs)
    df = OWID_ENV.read_sql(
        f"SELECT c.id, cc.slug FROM charts c JOIN chart_configs cc ON cc.id = c.configId WHERE {' OR '.join(where)}",
        params=params,
    )
    charts = {int(r["id"]): r["slug"] for r in df.to_dict("records") if chart_slug(r["slug"])}
    by_slug = {slug: {"id": cid, "slug": slug} for cid, slug in charts.items()}
    if charts:
        # Old slugs still reach the chart, so references may point at them.
        old = OWID_ENV.read_sql(
            "SELECT csr.slug AS old_slug, csr.chart_id FROM chart_slug_redirects csr WHERE csr.chart_id IN %(ids)s",
            params={"ids": tuple(charts)},
        )
        for r in old.to_dict("records"):
            cid = int(r["chart_id"])
            by_slug[r["old_slug"]] = {"id": cid, "slug": charts[cid]}

    # A subject that resolves to nothing is UNKNOWN, not "nothing references it". Report it
    # loudly — otherwise a typo, a deletion, or a mixed request reads as a clean blast-radius
    # result. Checked after the old-slug expansion, so passing an old slug isn't flagged.
    missing = [str(i) for i in chart_ids if i not in charts] + [s for s in chart_slugs if s not in by_slug]
    if missing:
        gap(f"{len(missing)} chart subject(s) did not resolve and were NOT swept: {sorted(missing)}")
        print("           A blank result for these means UNKNOWN, not 'nothing references them'.")
    return by_slug


def resolve_variable_ids(variable_ids: list[int], dataset_id: int | None) -> list[int]:
    """Requested indicator ids, checked against `variables`.

    An id that does not exist matches nothing in every downstream query, so the sweep
    would end with `references: 0` — the same output as a real indicator nothing points
    at. Report the unresolved ids, as `resolve_chart_subjects` does for charts, so a
    typo or a deleted indicator can never read as a clean blast radius.
    """
    ids = set(variable_ids)
    if ids:
        found = OWID_ENV.read_sql("SELECT id FROM variables WHERE id IN %(v)s", params={"v": tuple(sorted(ids))})
        resolved = {int(i) for i in found["id"]}
        missing = sorted(ids - resolved)
        if missing:
            gap(f"{len(missing)} requested indicator id(s) do not exist and were NOT swept: {missing}")
            print("           A blank result for these means UNKNOWN, not 'nothing references them'.")
        if not resolved and dataset_id is None:
            raise SystemExit("None of the requested --variable-ids exist in the grapher DB — nothing to sweep.")
        ids = resolved
    if dataset_id is not None:
        df = OWID_ENV.read_sql("SELECT id FROM variables WHERE datasetId = %(d)s", params={"d": dataset_id})
        if df.empty:
            gap(f"dataset {dataset_id} has no indicators — check the dataset id; nothing was swept for it")
        ids |= {int(i) for i in df["id"]}
    return sorted(ids)


# ----- Chart surfaces -------------------------------------------------------------


def sweep_gdoc_links(by_slug: dict[str, dict]) -> list[dict]:
    """Article links and embeds (posts_gdocs_links).

    `componentType` is the discriminator: a `span-*` value is a hyperlink in prose;
    anything else is a block-level component that renders the chart itself.
    """
    slugs = tuple(by_slug)
    df = OWID_ENV.read_sql(
        "SELECT pg.id AS gdoc_id, pg.slug AS post_slug, pg.type AS post_type, pg.published, "
        "       pgl.target, pgl.queryString, pgl.componentType, pgl.text "
        "FROM posts_gdocs_links pgl JOIN posts_gdocs pg ON pg.id = pgl.sourceId "
        "WHERE pgl.target IN %(s)s AND pgl.linkType IN ('grapher', 'guided-chart') ORDER BY pg.slug",
        params={"s": slugs},
    )
    out = []
    for r in df.to_dict("records"):
        component = r["componentType"] or ""
        subj = by_slug[r["target"]]
        out.append(
            rec(
                "chart",
                r["target"],
                subj["id"],
                "gdoc",
                LINK if component.startswith("span-") else EMBED,
                r["post_slug"],
                gdoc_path(r),
                surface_id=r["gdoc_id"],
                context=f"{component or 'unknown'} ({r['post_type']})",
                query_string=r["queryString"],
                text=r["text"],
                published=r["published"],
            )  # fmt: skip
        )
    return out


def sweep_articles_placing_narrative_charts(findings: list[dict]) -> list[dict]:
    """The articles that place each narrative chart already found — its second hop.

    A narrative-chart row says what has to change but not where the change lands: the chart
    itself is not in an article, articles place it **by name** in a `{.narrative-chart}` block.
    Replacing one therefore always includes an article edit, and without this hop the report
    names a narrative chart and leaves the operator to find its usages by hand.

    `posts_gdocs_links` records those placements with `linkType='narrative-chart'` and the name
    in `target` — the same table and column the admin's own references endpoint reads
    (`getNarrativeChartReferences` → `getPublishedLinksTo(…, ContentGraphLinkType.NarrativeChart)`).

    Unpublished drafts are kept, unlike that endpoint, which filters `published = TRUE`. A draft
    referencing the name does not affect readers but does affect the operator: it is the thing
    that surprises you at delete time, and it is carried with `published` so a consumer can rank
    it below the live ones rather than confuse the two.

    A data insight can also place a narrative chart through its front matter
    (`content->>'$."narrative-chart"'`), which writes no `posts_gdocs_links` row, so that key is
    read too. Missing it hid the insight carrying a narrative chart's own title claim.
    """
    names = sorted({str(f["where"]) for f in findings if f["surface"] == "narrative chart" and f.get("where")})
    if not names:
        return []
    df = OWID_ENV.read_sql(
        "SELECT pgl.target, pg.id AS gdoc_id, pg.slug AS post_slug, pg.type AS post_type, "
        "       pg.published, pgl.componentType, pgl.text, pgl.queryString "
        "FROM posts_gdocs_links pgl JOIN posts_gdocs pg ON pg.id = pgl.sourceId "
        "WHERE pgl.linkType = 'narrative-chart' AND pgl.target IN %(n)s ORDER BY pgl.target, pg.slug",
        params={"n": tuple(names)},
    )
    # The front-matter value is usually the name, but authors also paste the admin edit URL
    # (`.../admin/narrative-charts/<id>/edit`), so match the id in a URL to the name as well.
    name_by_id = {
        str(f["surface_id"]): str(f["where"]) for f in findings if f["surface"] == "narrative chart" and f.get("where")
    }
    df_front_matter = OWID_ENV.read_sql(
        "SELECT pg.content->>'$.\"narrative-chart\"' AS target, pg.id AS gdoc_id, pg.slug AS post_slug,"
        "       pg.type AS post_type, pg.published, '' AS queryString "
        "FROM posts_gdocs pg WHERE pg.type = 'data-insight'"
        "  AND pg.content->>'$.\"narrative-chart\"' IS NOT NULL AND pg.content->>'$.\"narrative-chart\"' <> ''",
    )
    # Keep what the doc actually holds: when it is a URL, that URL (not the name) is what an
    # operator has to search for in the doc.
    df_front_matter["raw_target"] = df_front_matter["target"]
    url_id = df_front_matter["target"].str.extract(r"/narrative-charts/(\d+)", expand=False)
    df_front_matter["target"] = url_id.map(name_by_id).fillna(df_front_matter["target"])
    df_front_matter = df_front_matter[df_front_matter["target"].isin(names)].sort_values(["target", "post_slug"])
    seen = {(r["target"], r["gdoc_id"]) for r in df.to_dict("records")}
    rows = df.to_dict("records") + [
        r for r in df_front_matter.to_dict("records") if (r["target"], r["gdoc_id"]) not in seen
    ]
    by_name = {str(f["where"]): f for f in findings if f["surface"] == "narrative chart"}
    out = []
    for r in rows:
        parent = by_name[r["target"]]
        out.append(
            rec(
                # The subject is the narrative chart, not the chart being retired: this row is
                # only reachable because that chart is, and `subject` has to be the string an
                # operator searches the doc for — which for a block placement is the name.
                "narrative chart",
                r["target"],
                parent["surface_id"],
                "gdoc (narrative chart)",
                EMBED,
                r["post_slug"],
                gdoc_path(r),
                surface_id=r["gdoc_id"],
                # The parenthesized type is load-bearing: `reference_report.page_type` reads it
                # to pick the public base, and a data insight or author page is not served at
                # the site root the way an article is.
                context=f"places narrative chart `{r['target']}` ({r['post_type']})",
                query_string=r["queryString"],
                # Deliberately left empty even when the column has something: a block placement
                # has no visible anchor text, so `find_in_doc` must fall through to the name,
                # which is what the ArchieML block actually spells out. The exception is a data
                # insight whose front matter holds the admin URL instead of the name: the URL is
                # what the doc contains, so it is the search string.
                text=r["raw_target"] if r.get("raw_target") and r["raw_target"] != r["target"] else "",
                published=r["published"],
            )  # fmt: skip
        )
    return out


def unwrap_redirect(target: str) -> str:
    """The real URL behind a `google.com/url?…` wrapper, which is what a raw link often is.

    Google Docs rewrites some pasted links into that wrapper, and the reference's own
    parameters — the `country=`/`time=` pins the downstream audits grade — sit
    percent-encoded inside the wrapper, behind its tracking query. Reading the target as-is
    would both match the path in the wrong place and hand those audits `sa=`/`usg=` instead
    of the pins.

    Both parameter spellings are read: docs-style wrappers carry the URL in `q`, search-style
    ones in `url` — and it is the `url` form that arrives fully percent-encoded, slashes
    included, so it is the one a path-based filter would otherwise never see.
    """
    if not target or not GOOGLE_REDIRECT_RE.match(target):
        return target or ""
    params = parse_qs(urlsplit(target).query)
    for key in ("q", "url"):
        inner = params.get(key, [""])[0]
        if inner.startswith("http"):
            return inner
    return target


def url_query(target: str, fallback: str = "") -> str:
    """Query string of a raw pasted URL, falling back to the column when it has none.

    `posts_gdocs_links.queryString` is populated for grapher-item links, but a
    `linkType='url'` row keeps its query inside `target` — so reading the column alone
    drops exactly the parameters that select a view, and the reported reference collapses
    to the base page.
    """
    without_fragment = (target or "").split("#", 1)[0]
    return without_fragment.split("?", 1)[1] if "?" in without_fragment else fallback


def sweep_gdoc_url_links(by_slug: dict[str, dict]) -> list[dict]:
    """Raw URL links (linkType='url') pointing at a live grapher page."""
    slugs = tuple(by_slug)
    # In batches, since `--datasette` sends the SQL in a GET URL that the server refuses past ~8 KB; a link matching
    # in two batches (the wrapper pattern, or one slug prefixing another) is kept once, by its id.
    frames = []
    for start in range(0, len(slugs), 40):
        batch = slugs[start : start + 40]
        clauses = " OR ".join(f"pgl.target LIKE %(t{i})s" for i in range(len(batch)))
        params: dict[str, str] = {f"t{i}": f"%/grapher/{s}%" for i, s in enumerate(batch)}
        params["wrap"] = WRAPPER_LIKE
        frames.append(
            OWID_ENV.read_sql(
                "SELECT pgl.id AS link_id, pg.id AS gdoc_id, pg.slug AS post_slug, pg.type AS post_type, "
                "       pg.published, pgl.target, pgl.queryString, pgl.componentType, pgl.text "
                f"FROM posts_gdocs_links pgl JOIN posts_gdocs pg ON pg.id = pgl.sourceId "
                f"WHERE pgl.linkType = 'url' AND ({clauses} OR pgl.target LIKE %(wrap)s)",
                params=params,
            )
        )
    df = pd.concat(frames, ignore_index=True).drop_duplicates("link_id") if frames else pd.DataFrame()
    out = []
    for r in df.to_dict("records"):
        target = unwrap_redirect(r["target"])
        if ARCHIVE_HOST in target:
            continue  # archived snapshots are frozen by design
        slug = target.split("/grapher/", 1)[-1].split("?")[0].split("#")[0].rstrip("/")
        if slug not in by_slug:
            continue
        component = r["componentType"] or ""
        out.append(
            rec(
                "chart",
                slug,
                by_slug[slug]["id"],
                "gdoc (url link)",
                LINK if component.startswith("span-") else EMBED,
                r["post_slug"],
                gdoc_path(r),
                surface_id=r["gdoc_id"],
                context=f"{component or 'unknown'} ({r['post_type']})",
                query_string=url_query(target, r["queryString"] or ""),
                text=r["text"],
                published=r["published"],
            )  # fmt: skip
        )
    return out


def sweep_explorer_charts(by_slug: dict[str, dict]) -> list[dict]:
    """Explorers referencing charts by id (explorer_charts)."""
    ids = tuple({v["id"] for v in by_slug.values()})
    df = OWID_ENV.read_sql(
        "SELECT ec.chartId AS chart_id, ec.explorerSlug, e.isPublished, cc.slug "
        "FROM explorer_charts ec JOIN explorers e ON e.slug = ec.explorerSlug "
        "JOIN charts c ON c.id = ec.chartId JOIN chart_configs cc ON cc.id = c.configId "
        "WHERE ec.chartId IN %(ids)s ORDER BY e.slug",
        params={"ids": ids},
    )
    return [
        rec(
            "chart",
            r["slug"],
            int(r["chart_id"]),
            "explorer",
            EMBED,
            r["explorerSlug"],
            f"/explorers/{r['explorerSlug']}",
            surface_id=r["explorerSlug"],
            context="references the chart by id",
            published=r["isPublished"],
        )  # fmt: skip
        for r in df.to_dict("records")
    ]


def sweep_narrative_charts_of_charts(by_slug: dict[str, dict]) -> list[dict]:
    """Narrative charts whose parent is one of these charts.

    Classified as `link`, not `embed`: a narrative chart owns a materialized full config
    of its own (written at creation) and renders from that, so unpublishing the parent
    does not touch what readers see. The parent is joined in only to build the "Explore
    the data" href from its slug, which a redirect covers.

    The href carries `queryParamsForParentChart`, so it is still worth checking — those
    params ride along to the target and can collide with an MDIM view's dimensions.
    """
    ids = tuple({v["id"] for v in by_slug.values()})
    df = OWID_ENV.read_sql(
        "SELECT nc.id, nc.name, nc.chartConfigId, nc.parentChartId AS chart_id, "
        "       nc.queryParamsForParentChart AS qp, cc.slug "
        "FROM narrative_charts nc JOIN charts c ON c.id = nc.parentChartId "
        "JOIN chart_configs cc ON cc.id = c.configId WHERE nc.parentChartId IN %(ids)s ORDER BY nc.name",
        params={"ids": ids},
    )
    out = []
    for r in df.to_dict("records"):
        params = parse_json_obj(r["qp"])
        out.append(
            rec(
                "chart",
                r["slug"],
                int(r["chart_id"]),
                "narrative chart",
                LINK,
                r["name"],
                f"/admin/narrative-charts/{r['id']}/edit",
                surface_id=int(r["id"]),
                # NOTE: a narrative chart's rendered config (chart_configs.config for the row
                # named by chartConfigId) is materialized and lags a
                # parent edit. To inspect one, use AdminAPI.get_narrative_chart(id)["configFull"]
                # rather than reading this row directly.
                config_id=r["chartConfigId"],
                context='renders its own config; only its "Explore the data" link uses the parent slug',
                query_string="&".join(f"{k}={v}" for k, v in sorted(params.items())),
            )  # fmt: skip
        )
    return out


def sweep_data_insights(by_slug: dict[str, dict]) -> list[dict]:
    """Data insights store the chart in content->>'$."grapher-url"', not in posts_gdocs_links."""
    # The slug is cut out of the URL in Python, so the query also runs on the Datasette copy (DuckDB has no
    # SUBSTRING_INDEX). Every data insight with a grapher-url comes back: a few thousand rows at most.
    df = OWID_ENV.read_sql(
        "SELECT pg.id AS gdoc_id, pg.slug AS post_slug, pg.published,"
        "       pg.content->>'$.\"grapher-url\"' AS grapher_url"
        " FROM posts_gdocs pg WHERE pg.type = 'data-insight'"
        "   AND pg.content->>'$.\"grapher-url\"' IS NOT NULL"
    )
    out = []
    for r in df.to_dict("records"):
        url = r["grapher_url"] or ""
        slug = url.rsplit("/grapher/", 1)[-1].split("?", 1)[0]
        if slug not in by_slug:
            continue
        out.append(
            rec(
                "chart",
                slug,
                by_slug[slug]["id"],
                "data insight",
                EMBED,
                r["post_slug"],
                f"/data-insights/{r['post_slug']}",
                surface_id=r["gdoc_id"],
                context="grapher-url in the insight's front matter",
                query_string=url.split("?", 1)[1] if "?" in url else "",
                published=r["published"],
            )  # fmt: skip
        )
    return out


def sweep_static_viz(by_slug: dict[str, dict]) -> list[dict]:
    df = OWID_ENV.read_sql(
        "SELECT sv.grapherSlug AS slug, sv.id FROM static_viz sv WHERE sv.grapherSlug IN %(s)s",
        params={"s": tuple(by_slug)},
    )
    return [
        rec(
            "chart",
            r["slug"],
            by_slug[r["slug"]]["id"],
            "static viz",
            EMBED,
            f"static_viz #{r['id']}",
            context="image built from the chart",
        )  # fmt: skip
        for r in df.to_dict("records")
    ]


def resolve_image_filenames(filenames: list[str]) -> list[str]:
    """The requested filenames that exist in the images library; a gap for each one that does not.

    A typo or a file missing from this database would otherwise return no rows, and an empty
    report reads as "nothing shows this image".
    """
    df = OWID_ENV.read_sql(
        "SELECT DISTINCT filename FROM images WHERE filename IN %(f)s", params={"f": tuple(filenames)}
    )
    found = set(df["filename"])
    for name in filenames:
        if name not in found:
            gap(f"image `{name}` is not in this database's images library, so no surface was swept for it")
    return [name for name in filenames if name in found]


def sweep_images(filenames: list[str]) -> list[dict]:
    """Every gdoc that shows an image from the library, and every static viz built on it.

    `posts_gdocs_x_images` records each image a gdoc renders, whatever block holds it (an
    `{.image}` block, a featured image, an image inside a fragment). A fragment has no page of its
    own: a data page shows it as an FAQ, so its rows carry no public path, and
    `sweep_fragment_data_pages` adds the data pages that show it. A `{.static-viz}` block writes
    no image row: it is a `posts_gdocs_links` row naming the static viz, found through the static
    viz built on the image.
    """
    df = OWID_ENV.read_sql(
        "SELECT i.id AS image_id, i.filename, pg.id AS gdoc_id, pg.slug AS post_slug, pg.type AS post_type, "
        "       pg.published, pg.content->>'$.\"featured-image\"' AS featured, pg.content->>'$.body' AS body "
        "FROM posts_gdocs_x_images x JOIN images i ON i.id = x.imageId JOIN posts_gdocs pg ON pg.id = x.gdocId "
        "WHERE i.filename IN %(f)s ORDER BY pg.slug",
        params={"f": tuple(filenames)},
    )
    out = []
    for r in df.to_dict("records"):
        fragment = r["post_type"] == "fragment"
        # One row per way the page holds the image, since each needs a different edit: the
        # featured image is front matter, an image block is body. A page can do both. An image
        # the body does not show either way (a fragment's FAQ entry) counts as an image block.
        featured = r["featured"] == r["filename"]
        in_body = r["filename"] in image_filenames_in(parse_json_list(r["body"]))
        blocks = (["featured image"] if featured else []) + (["image block"] if in_body or not featured else [])
        for block in blocks:
            out.append(
                rec(
                    "image",
                    r["filename"],
                    r["image_id"],
                    "gdoc fragment" if fragment else "gdoc",
                    EMBED,
                    r["post_slug"],
                    "" if fragment else gdoc_path(r),
                    surface_id=r["gdoc_id"],
                    context=f"{block} ({r['post_type']})",
                    published=r["published"],
                )  # fmt: skip
            )
    sv = OWID_ENV.read_sql(
        "SELECT sv.id, sv.name, i.filename FROM static_viz sv JOIN images i ON i.id IN (sv.imageId, sv.mobileImageId) "
        "WHERE i.filename IN %(f)s",
        params={"f": tuple(filenames)},
    )
    for r in sv.to_dict("records"):
        out.append(
            rec(
                "image",
                r["filename"],
                None,
                "static viz",
                EMBED,
                r["name"],
                f"/admin/static-viz/{r['id']}/edit",
                context="desktop or mobile image of the static viz",
            )  # fmt: skip
        )
    if sv.empty:
        return out
    # Gdocs showing those static viz: they pick up new images by name, but their prose still needs reading.
    links = OWID_ENV.read_sql(
        "SELECT DISTINCT pgl.target AS name, pg.id AS gdoc_id, pg.slug AS post_slug, pg.type AS post_type, pg.published "
        "FROM posts_gdocs_links pgl JOIN posts_gdocs pg ON pg.id = pgl.sourceId "
        "WHERE pgl.linkType = 'static-viz' AND pgl.target IN %(n)s ORDER BY pg.slug",
        params={"n": tuple(sv["name"].unique())},
    )
    files = sv.groupby("name")["filename"].apply(list).to_dict()
    for r in links.to_dict("records"):
        fragment = r["post_type"] == "fragment"
        for filename in files[r["name"]]:
            out.append(
                # The block names the viz, not the file: kept so a fragment's FAQ can be matched by it.
                {"static_viz": r["name"]}
                | rec(
                    "image",
                    filename,
                    None,
                    "gdoc fragment" if fragment else "gdoc",
                    EMBED,
                    r["post_slug"],
                    "" if fragment else gdoc_path(r),
                    surface_id=r["gdoc_id"],
                    context=f"static-viz block {r['name']} ({r['post_type']})",
                    published=r["published"],
                )  # fmt: skip
            )
    return out


def static_viz_names_in(node) -> set[str]:
    """Every static viz a `{.static-viz}` block names in a gdoc subtree."""
    found: set[str] = set()
    if isinstance(node, dict):
        if node.get("type") == "static-viz":
            value = node.get("value") if isinstance(node.get("value"), dict) else node
            if isinstance(value.get("name"), str):
                found.add(value["name"])
        for child in node.values():
            found |= static_viz_names_in(child)
    elif isinstance(node, list):
        for child in node:
            found |= static_viz_names_in(child)
    return found


def image_filenames_in(node) -> set[str]:
    """Every filename an image block names in a gdoc subtree, its `smallFilename` included.

    Compared exactly: a substring test on the serialized JSON matches `population.png` inside
    `world-population.png`, and sends the audit to the wrong FAQ entry.
    """
    found: set[str] = set()
    if isinstance(node, dict):
        if node.get("type") == "image":
            value = node.get("value") if isinstance(node.get("value"), dict) else node
            found |= {value[k] for k in ("filename", "smallFilename") if isinstance(value.get(k), str)}
        for child in node.values():
            found |= image_filenames_in(child)
    elif isinstance(node, list):
        for child in node:
            found |= image_filenames_in(child)
    return found


def sweep_fragment_data_pages(image_rows: list[dict]) -> list[dict]:
    """The data pages that show a fragment holding the image: its FAQ entries, by chart.

    A fragment gdoc holds many FAQs (`parsedFaqs`, keyed by fragment id); only the ones whose
    content names the image matter. A data page shows an FAQ through
    `posts_gdocs_variables_faqs`, on every published chart that plots one of its variables
    (live state from `charts.published`, as in `sweep_charts_of_indicators`).
    """
    out = []
    for f in [r for r in image_rows if r["surface"] == "gdoc fragment"]:
        content = OWID_ENV.read_sql(
            "SELECT content->>'$.parsedFaqs' AS faqs FROM posts_gdocs WHERE id = %(g)s", params={"g": f["surface_id"]}
        )["faqs"].iloc[0]
        faqs = parse_json_obj(content)
        if f.get("static_viz"):
            frags = [k for k, v in faqs.items() if f["static_viz"] in static_viz_names_in(v)]
        else:
            frags = [k for k, v in faqs.items() if f["subject"] in image_filenames_in(v)]
        # The page type stays last, in parentheses: the report reads it from there.
        block, _, ptype = f["context"].rpartition(" (")
        note = f"FAQ {', '.join(frags)}" if frags else "in no FAQ entry"
        charts = (
            OWID_ENV.read_sql(
                "SELECT DISTINCT faq.fragmentId, cc.slug, c.id AS chart_id FROM posts_gdocs_variables_faqs faq "
                "JOIN chart_dimensions cd ON cd.variableId = faq.variableId JOIN charts c ON c.id = cd.chartId "
                "JOIN chart_configs cc ON cc.id = c.configId "
                "WHERE faq.gdocId = %(g)s AND faq.fragmentId IN %(fr)s "
                "AND c.published ORDER BY cc.slug",
                params={"g": f["surface_id"], "fr": tuple(frags)},
            )
            if frags
            else None
        )
        if charts is None or charts.empty:
            note += ", shown on no published data page"
        f["context"] = f"{block}, {note} ({ptype}"
        for r in [] if charts is None else charts.to_dict("records"):
            out.append(
                rec(
                    "image",
                    f["subject"],
                    f["subject_id"],
                    "data page FAQ",
                    EMBED,
                    r["slug"],
                    f"/grapher/{r['slug']}",
                    surface_id=r["chart_id"],
                    context=f"FAQ {r['fragmentId']} from {f['where']}",
                )  # fmt: skip
            )
    return out


def sweep_key_charts(by_slug: dict[str, dict]) -> list[dict]:
    """Topic-page key-chart slots. MDIM tags don't participate in that rotation."""
    ids = tuple({v["id"] for v in by_slug.values()})
    df = OWID_ENV.read_sql(
        "SELECT ct.chartId AS chart_id, ct.tagId, t.name AS tag, ct.keyChartLevel, cc.slug "
        "FROM chart_tags ct JOIN tags t ON t.id = ct.tagId "
        "JOIN charts c ON c.id = ct.chartId JOIN chart_configs cc ON cc.id = c.configId "
        "WHERE ct.chartId IN %(ids)s AND ct.keyChartLevel > 0 ORDER BY t.name",
        params={"ids": ids},
    )
    return [
        rec(
            "chart",
            r["slug"],
            int(r["chart_id"]),
            "key chart",
            RENDER,
            r["tag"],
            surface_id=int(r["tagId"]),
            context=f"keyChartLevel={r['keyChartLevel']}",
        )  # fmt: skip
        for r in df.to_dict("records")
    ]


# Every featured metric, keyed by nothing but its URL string, so all three subject types match
# it in Python. Read once: a run can ask for charts, MDIMs and explorers in the same pass.
_FEATURED_METRICS: list[dict] | None = None


def featured_metric_rows() -> list[dict]:
    """The whole `featured_metrics` table, with its parent tag name.

    Read whole and filtered in Python, not joined or `LIKE`-matched, because the only handle a
    row carries is a URL: `LIKE '%/grapher/<slug>%'` cannot tell `/grapher/foo` from
    `/grapher/foo-bar`, and `SUBSTRING_INDEX(url, '/', -1)` — the wizard search-comparison
    app's spelling — returns `slug?a=b` whenever there is a query string, i.e. most MDIM and
    all explorer rows. A few hundred rows in total.
    """
    global _FEATURED_METRICS
    if _FEATURED_METRICS is None:
        df = OWID_ENV.read_sql(
            "SELECT fm.id, fm.url, fm.ranking, fm.incomeGroup, fm.boostInSearch, "
            "       t.name AS tag, t.id AS tag_id "
            "FROM featured_metrics fm JOIN tags t ON t.id = fm.parentTagId "
            "ORDER BY t.name, fm.ranking"
        )
        _FEATURED_METRICS = df.to_dict("records")
    return _FEATURED_METRICS


def sweep_featured_metrics(subject_type: str, by_pathname: dict[str, tuple]) -> list[dict]:
    """Topic-page featured-metric slots holding any of these pathnames.

    An editorial slot on a topic page, so `render` like a key chart — but held by URL rather
    than an id, and **a redirect does not rescue it**. The row is resolved only when Algolia
    indexes, by exact pathname AND exact query-param map, against published records. Retiring
    what it names therefore empties the slot silently until someone swaps the row, so swap it by
    hand before the migration. The old row keeps its ranking, but once deleted it can't be added
    back (creating a row validates that the slug resolves to something *published*).

    Matching is on pathname alone for the same reason: for an MDIM or explorer the row's query
    string IS the view, so a params-equal test would drop the rows a migration most needs to
    see — those whose params no longer name a live view. They travel in `query_string` instead,
    for the caller to compare with the machinery it already has.

    `by_pathname` maps each pathname reaching the subject to its `(subject, subject_id)`, so a
    chart subject can pass every old slug alongside the current one.
    """
    out = []
    for r in featured_metric_rows():
        url = unwrap_redirect(r["url"])
        hit = by_pathname.get(url_pathname(url))
        if hit is None:
            continue
        subject, subject_id = hit
        boost = " boostInSearch" if r["boostInSearch"] else ""
        out.append(
            rec(
                subject_type,
                subject,
                subject_id,
                "featured metric",
                RENDER,
                r["tag"],
                "/admin/featured-metrics",
                surface_id=int(r["id"]),
                context=f"ranking={r['ranking']} incomeGroup={r['incomeGroup']}{boost}",
                query_string=url_query(url),
            )  # fmt: skip
        )
    return out


# There is deliberately no WordPress sweep. The `posts` mirror is dead: every published row
# that links a chart 404s on the live site, and none of those slugs exists as a published
# gdoc, so they are not migrated content the gdoc sweeps already cover. The sweep that used
# to live here also never worked — it matched `posts_links.target LIKE '%/grapher/%'`, but
# that column holds the bare slug for `linkType='grapher'` rows, so it returned nothing while
# 676 such links existed. Reinstating it would surface references to pages that all 404.


# ----- Indicator surfaces ---------------------------------------------------------


def parse_json_obj(value) -> dict:
    if not value:
        return {}
    if isinstance(value, dict):
        return value
    try:
        parsed = json.loads(value)
    except (json.JSONDecodeError, TypeError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def parse_json_list(value) -> list:
    if not value:
        return []
    if isinstance(value, list):
        return value
    try:
        parsed = json.loads(value)
    except (json.JSONDecodeError, TypeError):
        return []
    return parsed if isinstance(parsed, list) else []


def sweep_charts_of_indicators(variable_ids: list[int]) -> list[dict]:
    """Charts rendering these indicators. Drafts can have no slug — they still render.

    `charts.publishedAt` is the first-publish timestamp and survives an unpublish, so it
    would report already-retired charts as live and have their references graded for
    reader impact. The live state is `charts.published`.
    """
    df = OWID_ENV.read_sql(
        "SELECT DISTINCT cd.variableId, c.id AS chart_id, cc.id AS config_id, cc.slug, "
        "       c.published = 1 AS published, "
        "       c.isInheritanceEnabled AS inheritance "
        "FROM chart_dimensions cd JOIN charts c ON c.id = cd.chartId "
        "JOIN chart_configs cc ON cc.id = c.configId WHERE cd.variableId IN %(ids)s ORDER BY cc.slug",
        params={"ids": tuple(variable_ids)},
    )
    out = []
    for r in df.to_dict("records"):
        slug = chart_slug(r["slug"])
        out.append(
            rec(
                "indicator",
                str(r["variableId"]),
                int(r["variableId"]),
                "chart",
                RENDER,
                # A chart can have no slug (drafts never given one). Label it by id rather
                # than emitting a null `where`, which breaks any caller that sorts or groups.
                slug or f"(chart {r['chart_id']}, no slug)",
                f"/grapher/{slug}" if slug else "",
                surface_id=int(r["chart_id"]),
                config_id=r["config_id"],
                context=f"inheritance {'on' if r['inheritance'] else 'off'}"
                + ("" if slug else " — draft with no slug"),
                published=r["published"],
            )  # fmt: skip
        )
    return out


def entry_variable_id(entry, by_path: dict[str, int]) -> int | None:
    """A `views[].indicators.*` entry -> variable id, tolerating every stored shape.

    Entries are stored as an int id, a dict carrying `id`, a dict carrying only
    `catalogPath`, or a bare catalogPath string. `by_path` maps the catalog paths of the
    *requested* variables, so a path we don't care about resolves to None either way.
    """
    if isinstance(entry, dict):
        if entry.get("id") is not None:
            return int(entry["id"])
        path = entry.get("catalogPath")
        return by_path.get(path) if path else None
    if isinstance(entry, bool):  # bool is an int subclass — never a variable id
        return None
    if isinstance(entry, int):
        return entry
    if isinstance(entry, str):
        return by_path.get(entry)
    return None


def catalog_paths_of(variable_ids: list[int]) -> dict[str, int]:
    """{catalogPath -> variable id} for the requested variables, for catalogPath-only configs."""
    df = OWID_ENV.read_sql(
        "SELECT id, catalogPath FROM variables WHERE id IN %(ids)s AND catalogPath IS NOT NULL",
        params={"ids": tuple(variable_ids)},
    )
    return {str(p): int(i) for i, p in zip(df["id"], df["catalogPath"])}


def sweep_mdim_views_of_indicators(variable_ids: list[int]) -> list[dict]:
    """MDIM views rendering these indicators.

    multi_dim_x_chart_configs.variableId records only the FIRST y indicator, so a view
    plotting several indicators is invisible to that join — scan the stored configs as
    well. Findings are keyed by (mdim, view, indicator), not by view: one view can render
    several of the requested indicators, and each of them is a separate reference. Keying
    by view alone would let the join's single row mask every other indicator in it.
    """
    ids = set(variable_ids)
    by_path = catalog_paths_of(variable_ids)
    out: list[dict] = []
    seen: set[tuple] = set()

    # Index each view's dimensions by its fullConfigId. Dimensions are what a preview URL
    # needs, and taking them from the config avoids splitting viewId on "__" — a choice
    # slug may itself contain underscores.
    configs = OWID_ENV.read_sql("SELECT slug, catalogPath, published, config FROM multi_dim_data_pages")
    parsed = []
    dims_by_config_id: dict[str, dict] = {}
    for row in configs.to_dict("records"):
        cfg = row["config"]
        cfg = json.loads(cfg) if isinstance(cfg, str) else (cfg or {})
        parsed.append((row, cfg))
        for view in cfg.get("views", []):
            if view.get("fullConfigId"):
                dims_by_config_id[view["fullConfigId"]] = view.get("dimensions") or {}

    def emit(slug, catalog_path, published, view_id, variable_id, config_id, surface_id, dims, note=""):
        if (slug, view_id, variable_id) in seen:
            return
        seen.add((slug, view_id, variable_id))
        out.append(
            rec(
                "indicator",
                str(variable_id),
                variable_id,
                "mdim view",
                RENDER,
                f"{slug}:{view_id}",
                f"/grapher/{slug}",
                surface_id=surface_id,
                config_id=config_id,
                context=catalog_path + note,
                query_string=urlencode(sorted(dims.items())) if dims else "",
                published=published,
            )  # fmt: skip
        )

    df = OWID_ENV.read_sql(
        "SELECT mx.variableId, mx.id AS mx_id, mx.chartConfigId, md.slug, md.catalogPath, md.published, mx.viewId "
        "FROM multi_dim_x_chart_configs mx JOIN multi_dim_data_pages md ON md.id = mx.multiDimId "
        "WHERE mx.variableId IN %(ids)s",
        params={"ids": tuple(variable_ids)},
    )
    for r in df.to_dict("records"):
        emit(
            r["slug"], r["catalogPath"], r["published"], r["viewId"], int(r["variableId"]),
            r["chartConfigId"], int(r["mx_id"]), dims_by_config_id.get(r["chartConfigId"], {}),
        )  # fmt: skip

    # The join above records ONE variableId per view, so walk the configs for the rest.
    for row, cfg in parsed:
        for view in cfg.get("views", []):
            dims = view.get("dimensions") or {}
            view_id = "__".join(f"{k}={v}" for k, v in sorted(dims.items()))
            indicators = view.get("indicators") or {}
            for slot in ("y", "x", "size", "color"):
                entries = indicators.get(slot)
                if entries is None:
                    continue
                for e in entries if isinstance(entries, list) else [entries]:
                    vid = entry_variable_id(e, by_path)
                    if vid in ids:
                        emit(
                            row["slug"], row["catalogPath"], row["published"], view_id, int(vid),
                            view.get("fullConfigId"), None, dims,
                        )  # fmt: skip
    return out


def sweep_narrative_charts_of_mdim_views(mdim_rows: list[dict]) -> list[dict]:
    """Narrative charts whose parent is one of these MDIM views.

    A narrative chart can hang off an MDIM view as well as off a chart, and it carries
    its own config — so a sweep that only walks charts leaves that config unaudited.
    Both branches of the MDIM sweep record the view's `chart_configs` id, which is
    `multi_dim_x_chart_configs.chartConfigId`, so that is the join back.

    One view can render several of the requested indicators — the MDIM sweep emits a row
    per (mdim, view, indicator) for exactly that reason — so the parents are kept as a
    LIST per config. Keyed by config alone, only the last indicator would survive, and
    every per-indicator consumer would read "no narrative reference" for the others.
    """
    by_config: dict[str, list[dict]] = defaultdict(list)
    for r in mdim_rows:
        if r["config_id"]:
            by_config[r["config_id"]].append(r)
    if not by_config:
        return []
    df = OWID_ENV.read_sql(
        "SELECT nc.id, nc.name, nc.chartConfigId, mx.chartConfigId AS view_config_id, "
        "       mx.viewId, md.slug, md.published "
        "FROM narrative_charts nc JOIN multi_dim_x_chart_configs mx ON mx.id = nc.parentMultiDimXChartConfigId "
        "JOIN multi_dim_data_pages md ON md.id = mx.multiDimId "
        "WHERE mx.chartConfigId IN %(c)s ORDER BY nc.name",
        params={"c": tuple(by_config)},
    )
    out = []
    for r in df.to_dict("records"):
        # The query is filtered on the keys of `by_config`, so a miss is impossible — but
        # fall back to one blank parent rather than dropping the narrative chart entirely,
        # since an unattributed row is still a surface someone has to look at.
        for parent in by_config.get(r["view_config_id"]) or [{}]:
            out.append(
                rec(
                    "indicator",
                    parent.get("subject", ""),
                    parent.get("subject_id"),
                    "narrative chart",
                    EMBED,
                    r["name"],
                    f"/admin/narrative-charts/{r['id']}/edit",
                    surface_id=int(r["id"]),
                    # NOTE: as for chart-parented narrative charts, read the merged config via
                    # AdminAPI.get_narrative_chart(id)["configFull"] — the stored row lags a
                    # parent edit until the child is re-saved.
                    config_id=r["chartConfigId"],
                    context=f"pinned to MDIM view {r['slug']}:{r['viewId']}",
                    published=r["published"],
                )  # fmt: skip
            )
    return out


def sweep_explorer_views_of_indicators(variable_ids: list[int]) -> list[dict]:
    """Explorer views rendering these indicators — one row per view, with its config id.

    `explorer_variables` records which explorers use an indicator, not which of their
    views do, and an explorer-level aggregate gives a caller nothing to inspect: the
    pinned entities and time bounds live in each view's own grapher config. That link
    is `explorer_views.chartConfigId` -> `chart_configs`, so narrow to the explorers
    that use the indicators, then match inside their view configs. Every row then
    carries a `config_id`, like a chart or an MDIM view.
    """
    ids = set(variable_ids)
    try:
        used = OWID_ENV.read_sql(
            "SELECT ev.variableId, ev.explorerSlug, e.isPublished "
            "FROM explorer_variables ev JOIN explorers e ON e.slug = ev.explorerSlug "
            "WHERE ev.variableId IN %(ids)s GROUP BY ev.variableId, ev.explorerSlug, e.isPublished",
            params={"ids": tuple(variable_ids)},
        )
    except Exception as e:  # noqa: BLE001 - table shape varies across environments
        gap(f"explorer_variables sweep skipped ({type(e).__name__}) — explorers on these indicators were NOT checked")
        return []
    if used.empty:
        return []
    published = {r["explorerSlug"]: r["isPublished"] for r in used.to_dict("records")}

    views = OWID_ENV.read_sql(
        "SELECT ev.explorerSlug, ev.viewId, ev.dimensions, ev.chartConfigId, "
        "       cc.config->'$.dimensions' AS config_dimensions "
        "FROM explorer_views ev JOIN chart_configs cc ON cc.id = ev.chartConfigId "
        "WHERE ev.explorerSlug IN %(s)s ORDER BY ev.explorerSlug, ev.viewId",
        params={"s": tuple(published)},
    )
    out, covered = [], set()
    for r in views.to_dict("records"):
        hits = sorted(
            {
                int(d["variableId"])
                for d in parse_json_list(r["config_dimensions"])
                if isinstance(d, dict) and d.get("variableId") in ids
            }
        )
        if not hits:
            continue
        covered.update((vid, r["explorerSlug"]) for vid in hits)
        # `explorer_views.dimensions` holds the choice labels an explorer URL uses
        # verbatim, so they double as the query string that opens this exact view.
        choices = parse_json_obj(r["dimensions"])
        # One row per matching indicator, as `sweep_charts_of_indicators` does: a view
        # plotting two of them is a reference for both, and attributing it to only one
        # would report the other as unreferenced.
        for vid in hits:
            out.append(
                rec(
                    "indicator",
                    str(vid),
                    vid,
                    "explorer view",
                    RENDER,
                    f"{r['explorerSlug']}:{r['viewId']}",
                    f"/explorers/{r['explorerSlug']}",
                    surface_id=r["explorerSlug"],
                    config_id=r["chartConfigId"],
                    context=" · ".join(f"{k}: {v}" for k, v in sorted(choices.items())),
                    query_string=urlencode(sorted(choices.items())) if choices else "",
                    published=published[r["explorerSlug"]],
                )  # fmt: skip
            )
    # An indicator can be registered against an explorer whose view configs never name
    # it (a stale row, or views built outside `explorer_views`). Keep the explorer-level
    # reference for those instead of dropping it — the empty `config_id` is the signal
    # that there is no view config to inspect.
    for r in used.to_dict("records"):
        if (int(r["variableId"]), r["explorerSlug"]) in covered:
            continue
        out.append(
            rec(
                "indicator",
                str(r["variableId"]),
                int(r["variableId"]),
                "explorer",
                RENDER,
                r["explorerSlug"],
                f"/explorers/{r['explorerSlug']}",
                surface_id=r["explorerSlug"],
                context="used by the explorer, but no view config records it — nothing to inspect",
                published=r["isPublished"],
            )  # fmt: skip
        )
    return out


# ----- MDIM / explorer subjects ---------------------------------------------------


def sweep_mdim_subject(mdim: str) -> list[dict]:
    df = OWID_ENV.read_sql(
        "SELECT id, slug, catalogPath FROM multi_dim_data_pages WHERE slug = %(m)s OR catalogPath = %(m)s",
        params={"m": mdim},
    )
    if df.empty:
        print(f"  (MDIM not found: {mdim})")
        return []
    row = df.to_dict("records")[0]
    slug, mdim_id = row["slug"], int(row["id"])
    out = []

    links = OWID_ENV.read_sql(
        "SELECT pg.id AS gdoc_id, pg.slug AS post_slug, pg.type AS post_type, pg.published, "
        "       pgl.queryString, pgl.componentType, pgl.text "
        "FROM posts_gdocs_links pgl JOIN posts_gdocs pg ON pg.id = pgl.sourceId "
        "WHERE pgl.target = %(s)s AND pgl.linkType IN ('grapher', 'guided-chart')",
        params={"s": slug},
    )
    for r in links.to_dict("records"):
        component = r["componentType"] or ""
        out.append(
            rec(
                "mdim",
                slug,
                mdim_id,
                "gdoc",
                LINK if component.startswith("span-") else EMBED,
                r["post_slug"],
                gdoc_path(r),
                surface_id=r["gdoc_id"],
                context=f"{component or 'unknown'} ({r['post_type']})",
                query_string=r["queryString"],
                text=r["text"],
                published=r["published"],
            )  # fmt: skip
        )

    # An article can paste the MDIM's URL instead of linking it as a grapher item, which
    # lands in the same table as `linkType='url'`. The chart sweep already covers that row
    # shape; without the counterpart here a direct --mdim report can miss reader-facing
    # references entirely. The SQL prefilter is loose, so the path segment is re-checked in
    # Python — otherwise a longer slug that merely starts with this one matches too.
    raw = OWID_ENV.read_sql(
        "SELECT pg.id AS gdoc_id, pg.slug AS post_slug, pg.type AS post_type, pg.published, "
        "       pgl.target, pgl.componentType, pgl.text "
        "FROM posts_gdocs_links pgl JOIN posts_gdocs pg ON pg.id = pgl.sourceId "
        "WHERE pgl.linkType = 'url' AND (pgl.target LIKE %(t)s OR pgl.target LIKE %(wrap)s)",
        params={"t": f"%/grapher/{slug}%", "wrap": WRAPPER_LIKE},
    )
    for r in raw.to_dict("records"):
        target = unwrap_redirect(r["target"])
        # As in the explorer pass: compare the unwrapped url's pathname, so a link that merely
        # names this slug inside another page's query is not counted as a reference to it.
        if url_pathname(target) != f"/grapher/{slug}":
            continue
        if ARCHIVE_HOST in target:
            continue  # archived snapshots are frozen by design
        component = r["componentType"] or ""
        out.append(
            rec(
                "mdim",
                slug,
                mdim_id,
                "gdoc (url link)",
                LINK if component.startswith("span-") else EMBED,
                r["post_slug"],
                gdoc_path(r),
                surface_id=r["gdoc_id"],
                context=f"raw URL, {component or 'unknown'} ({r['post_type']})",
                # A raw URL carries its parameters in the target itself, so this SELECT omits
                # `pgl.queryString` and `url_query` is called without a fallback. That column
                # IS populated on some `linkType='url'` rows — but never on one whose target
                # has no `?`, so the fallback it would feed is unreachable (checked against
                # production 2026-07: 652 such rows, all of them with the query in the target).
                query_string=url_query(target),
                text=r["text"],
                published=r["published"],
            )  # fmt: skip
        )

    nc = OWID_ENV.read_sql(
        "SELECT nc.id, nc.name, nc.chartConfigId, mx.viewId FROM narrative_charts nc "
        "JOIN multi_dim_x_chart_configs mx ON mx.id = nc.parentMultiDimXChartConfigId "
        "WHERE mx.multiDimId = %(id)s",
        params={"id": mdim_id},
    )
    for r in nc.to_dict("records"):
        out.append(
            rec(
                "mdim",
                slug,
                mdim_id,
                "narrative chart",
                EMBED,
                r["name"],
                f"/admin/narrative-charts/{r['id']}/edit",
                surface_id=int(r["id"]),
                config_id=r["chartConfigId"],
                context=f"pinned to view {r['viewId']} — blocks re-publish if that view disappears",
            )  # fmt: skip
        )

    redirects = OWID_ENV.read_sql(
        "SELECT source FROM multi_dim_redirects WHERE multiDimId = %(id)s", params={"id": mdim_id}
    )
    for r in redirects.to_dict("records"):
        out.append(rec("mdim", slug, mdim_id, "redirect", LINK, r["source"], r["source"], context="redirects here"))

    # An MDIM's featured-metric rows live under `/grapher/<slug>`, same namespace as a chart's:
    # multi-dims are served from `/grapher/`, so one pathname covers both. A row with no query
    # string names the MDIM's default view.
    out += sweep_featured_metrics("mdim", {f"/grapher/{slug}": (slug, mdim_id)})
    return out


def sweep_explorer_subject(explorer: str) -> list[dict]:
    # An unknown slug matches nothing in every query below, so a run would end with
    # `references: 0` — the same output as an explorer nothing points at. But unlike a chart,
    # an explorer that is GONE is the normal end state of a migration, and pages can still
    # link to it: every query here keys on the slug, not on a row id, so they all work for a
    # deleted explorer. So record a gap and keep sweeping instead of returning empty — a
    # retired explorer's leftover links are exactly what someone needs to find, and
    # returning [] hid them. A typo now surfaces as a gap rather than a bare print.
    if OWID_ENV.read_sql("SELECT slug FROM explorers WHERE slug = %(s)s", params={"s": explorer}).empty:
        gap(
            f"explorer '{explorer}' is not in the `explorers` table — swept its references anyway "
            "(already retired?). If the slug is simply wrong, every count for it is a false zero."
        )

    df = OWID_ENV.read_sql(
        "SELECT pg.id AS gdoc_id, pg.slug AS post_slug, pg.type AS post_type, pg.published, "
        "       pgl.target, pgl.queryString, pgl.componentType, pgl.text "
        "FROM posts_gdocs_links pgl JOIN posts_gdocs pg ON pg.id = pgl.sourceId "
        "WHERE pgl.linkType = 'explorer' AND pgl.target = %(s)s",
        params={"s": explorer},
    )
    out = []
    for r in df.to_dict("records"):
        component = r["componentType"] or ""
        out.append(
            rec(
                "explorer",
                explorer,
                None,
                "gdoc",
                LINK if component.startswith("span-") else EMBED,
                r["post_slug"],
                gdoc_path(r),
                surface_id=r["gdoc_id"],
                context=f"{component or 'unknown'} ({r['post_type']})",
                query_string=r["queryString"],
                text=r["text"],
                published=r["published"],
            )  # fmt: skip
        )

    # An article can paste the explorer's URL instead of linking it as an explorer item,
    # which lands in the same table as `linkType='url'` and is invisible to the typed query
    # above — exactly the gap the MDIM sweep closes with its own raw-URL pass. Those rows
    # carry the `country=`/`time=` pins the downstream audits grade, so leaving them out
    # lets a pin escape while the report still reads as full coverage. Same shape as the
    # MDIM pass: loose SQL prefilter, path re-checked in Python so a longer slug that merely
    # starts with this one does not match.
    raw = OWID_ENV.read_sql(
        "SELECT pg.id AS gdoc_id, pg.slug AS post_slug, pg.type AS post_type, pg.published, "
        "       pgl.target, pgl.componentType, pgl.text "
        "FROM posts_gdocs_links pgl JOIN posts_gdocs pg ON pg.id = pgl.sourceId "
        "WHERE pgl.linkType = 'url' AND (pgl.target LIKE %(t)s OR pgl.target LIKE %(wrap)s)",
        params={"t": f"%/explorers/{explorer}%", "wrap": WRAPPER_LIKE},
    )
    for r in raw.to_dict("records"):
        target = unwrap_redirect(r["target"])
        # Pathname of the UNWRAPPED url: a gdoc link to another page that merely carries this
        # explorer's URL in its query or fragment does not navigate here, and a non-span
        # component would be emitted as a RED row, which blocks the redirect preflight.
        if url_pathname(target) != f"/explorers/{explorer}":
            continue
        if ARCHIVE_HOST in target:
            continue  # archived snapshots are frozen by design
        component = r["componentType"] or ""
        out.append(
            rec(
                "explorer",
                explorer,
                None,
                "gdoc (url link)",
                LINK if component.startswith("span-") else EMBED,
                r["post_slug"],
                gdoc_path(r),
                surface_id=r["gdoc_id"],
                context=f"raw URL, {component or 'unknown'} ({r['post_type']})",
                # As in the MDIM pass: a raw URL carries its parameters in the target, so the
                # SELECT omits `pgl.queryString` and `url_query` needs no fallback.
                query_string=url_query(target),
                text=r["text"],
                published=r["published"],
            )  # fmt: skip
        )

    out += sweep_explorer_inbound_redirects(explorer)
    out += sweep_featured_metrics("explorer", {f"/explorers/{explorer}": (explorer, None)})
    return out


def sweep_explorer_inbound_redirects(explorer: str) -> list[dict]:
    """Site redirects pointing AT this explorer.

    Symmetric with the `redirect` surface the MDIM subject already reports, and load-bearing
    rather than informational: an explorer path that is the target of a site redirect cannot
    be given an MDIM redirect at all — the admin endpoint rejects it as a chain, and because
    it caches its per-source checks, that one row fails every entry for the explorer. So this
    is a blocker a consumer needs to surface before it tries to apply anything.

    The `LIKE` prefilter is re-checked in Python for the same reason the URL passes are: a
    prefix match would let `/explorers/inequality-wb` answer for `inequality`.
    """
    df = OWID_ENV.read_sql(
        "SELECT id, source, target FROM redirects WHERE target LIKE %(like)s",
        params={"like": f"%/explorers/{explorer}%"},
    )
    out = []
    for r in df.to_dict("records"):
        # Pathname equality, via the same helper the preflight blocks on: a redirect to another
        # page that merely names this explorer in its query or fragment is not an inbound chain.
        if url_pathname(r["target"]) != f"/explorers/{explorer}":
            continue
        out.append(
            rec(
                "explorer",
                explorer,
                None,
                "site redirect",
                LINK,
                r["source"],
                r["source"],
                surface_id=int(r["id"]),
                context=f"site redirect id={r['id']} points here — blocks creating an MDIM redirect (chain)",
                query_string=url_query(r["target"]),
            )  # fmt: skip
        )
    return out


def sweep_containers_for_articles(mdim_rows: list[dict], explorer_rows: list[dict]) -> list[dict]:
    """Article references to the MDIMs / explorers whose views render the subject indicators.

    The transitive chart hop only finds articles that name a *chart*. An article that
    links the MDIM page or the explorer itself references the indicators just as much,
    and carries the same `country=`/`time=` pins the downstream audits grade — so walk
    the containers too. Rows keep their container as the subject: the reference is to
    the page, not to any one indicator inside it.

    Article surfaces AND the containers' featured-metric slots are kept. The narrative-chart
    and redirect rows these sweeps also return are dropped, because the indicator path emits
    those itself and keeping them here would double-count.
    """
    mdims = sorted({f["where_path"].rsplit("/", 1)[-1] for f in mdim_rows if f["where_path"]})
    explorers = sorted({f["surface_id"] for f in explorer_rows if f["surface_id"]})
    if not mdims and not explorers:
        return []
    print(f"  transitive: sweeping articles for {len(mdims)} MDIM(s) and {len(explorers)} explorer(s)")
    # Featured metrics ride along with the article surfaces. The filter exists to drop the
    # narrative-chart and redirect rows these sweeps also return, because the indicator path
    # emits those elsewhere and they would double-count — but nothing else emits a CONTAINER's
    # featured-metric rows, so filtering them out left an indicator reachable only through a
    # featured MDIM/explorer view reporting a false clean.
    kept = (*GDOC_SURFACES, "featured metric")
    out = []
    for slug in mdims:
        out += [f for f in sweep_mdim_subject(slug) if f["surface"] in kept]
    for slug in explorers:
        out += [f for f in sweep_explorer_subject(slug) if f["surface"] in kept]
    return out


# ----- Reporting -------------------------------------------------------------------


def topic_names(findings: list[dict]) -> list[str]:
    """The names of the topic tags on the charts found, the words an article on the subject is likely to use."""
    ids = sorted({int(f["surface_id"]) for f in findings if f["surface"] == "chart" and f["surface_id"]})
    if not ids:
        return []
    df = OWID_ENV.read_sql(
        "SELECT DISTINCT t.name FROM chart_tags ct JOIN tags t ON t.id = ct.tagId WHERE ct.chartId IN %(c)s ORDER BY t.name",
        params={"c": tuple(ids)},
    )
    return [n for n in df["name"] if n not in GENERIC_TAGS]


def sweep_text_mentions(terms: list[str], linked: set[str]) -> list[dict]:
    """Documents whose text holds one of the terms next to a figure and that no finding already names, most such
    sentences first. The text comes from `content`, since `markdown` leaves out callouts and chart stories."""
    if not terms:
        return []
    rows: dict[str, dict] = {}
    for term in dict.fromkeys(t.lower() for t in terms):
        pattern = "%" + term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
        df = OWID_ENV.read_sql(
            "SELECT pg.id AS gdoc_id, pg.slug, pg.type, pg.published, pg.content FROM posts_gdocs pg "
            "WHERE LOWER(pg.content) LIKE %(p)s AND pg.type <> 'fragment'",
            params={"p": pattern},
        )
        rows |= {str(r["gdoc_id"]): r for r in df.to_dict("records")}
    out = []
    for gdoc_id, r in rows.items():
        if gdoc_id in linked:
            continue
        sentences = sentences_with_figures(gdoc_text(parse_json_obj(r["content"])), terms)
        if sentences:
            out.append({
                "surface_id": gdoc_id, "slug": r["slug"], "type": r["type"], "published": bool(r["published"]),
                "doc": f"https://docs.google.com/document/d/{gdoc_id}/edit", "sentences": sentences,
            })  # fmt: skip
    out.sort(key=lambda m: (not m["published"], -len(m["sentences"]), m["slug"] or ""))
    print(f"  text mentions: {len(out)} document(s) write about {', '.join(terms)} with figures and link none of the above")
    return out


def gdoc_text(content) -> str:
    """A document's prose: its title and every paragraph, whatever block holds it, with the spans of a paragraph joined."""
    parts: list[str] = []

    def spans(node) -> str:
        if isinstance(node, list):
            return "".join(spans(n) for n in node)
        if isinstance(node, dict):
            return str(node.get("text") or "") + spans(node.get("children") or [])
        return ""

    def walk(node) -> None:
        if isinstance(node, list):
            if node and all(isinstance(n, dict) and "spanType" in n for n in node):
                parts.append(spans(node))
                return
            for n in node:
                walk(n)
        elif isinstance(node, dict):
            for key, value in node.items():
                if key in ("title", "subtitle", "excerpt") and isinstance(value, str):
                    parts.append(value)
                else:
                    walk(value)

    walk(content)
    return "\n".join(parts)


def sentences_with_figures(text: str, terms: list[str]) -> list[str]:
    """The distinct sentences that hold one of the terms and a digit, or that follow one with the term and hold a
    figure themselves ("It gave $62 billion")."""
    term = re.compile(r"\b(?:" + "|".join(re.escape(t) for t in terms) + r")", re.IGNORECASE)
    found = []
    for paragraph in text.splitlines():
        about = False
        for sentence in re.split(r"(?<=[.!?])\s+", paragraph):
            about = about or bool(term.search(sentence))
            if about and re.search(r"\d", sentence):
                found.append(" ".join(sentence.split()))
    return list(dict.fromkeys(found))


def mentions_markdown(mentions: list[dict]) -> str:
    lines = ["", "## Documents that write about the topic without linking it", "",
             "Candidates to read, not references: figures typed in a sentence or drawn in a static image.", ""]  # fmt: skip
    for m in mentions:
        state = "" if m["published"] else ", not published"
        lines.append(f"- [{m['slug'] or m['surface_id']}]({m['doc']}) ({m['type']}{state}): {len(m['sentences'])} sentence(s) "
                     f"with a figure, e.g. \"{m['sentences'][0][:200]}\"")  # fmt: skip
    return "\n".join(lines) + "\n"


def summarize(findings: list[dict]) -> None:
    by_kind: dict[str, int] = defaultdict(int)
    by_surface: dict[str, int] = defaultdict(int)
    for f in findings:
        by_kind[f["kind"]] += 1
        by_surface[f["surface"]] += 1
    print(f"\nreferences: {len(findings)}  " + "  ".join(f"{k}: {n}" for k, n in sorted(by_kind.items())))
    for surface in sorted(by_surface):
        print(f"  {surface}: {by_surface[surface]}")
    unpublished = sum(1 for f in findings if not f["published"])
    if unpublished:
        print(f"  ({unpublished} on unpublished/draft sources)")


GDOC_SURFACES = ("gdoc", "gdoc (url link)", "data insight")

# What `write_markdown` renders with the Google-Doc columns (doc edit link, admin preview,
# find-in-doc hint). A narrative-chart placement lives in a gdoc too and exists precisely to
# locate an article edit, so it needs those links — but it stays OUT of `GDOC_SURFACES`,
# which consumers use to COUNT a subject's own article references: a placement references
# the narrative chart, not the chart under audit, so counting it there would overstate both.
GDOC_RENDERED_SURFACES = (*GDOC_SURFACES, "gdoc (narrative chart)", "gdoc fragment")


def gdoc_preview_url(f: dict, admin: str) -> str:
    """Admin preview of the article itself — renders the gdoc, including unpublished drafts."""
    return f"{admin}/gdocs/{f['surface_id']}/preview" if f["surface_id"] else ""


def doc_url(f: dict) -> str:
    """Google Doc edit URL. posts_gdocs.id IS the Google Doc id, so this is a direct link."""
    return f"https://docs.google.com/document/d/{f['surface_id']}/edit" if f["surface_id"] else ""


def admin_url(where_path: str, host: str, admin: str = "") -> str:
    """Absolute URL for a `where_path`, routing admin routes to the admin origin.

    `admin` is an admin ROOT (".../admin"), while an admin `where_path` already starts
    with `/admin/`, so the root's own suffix has to come off before joining or the result
    carries `/admin/admin/`.
    """
    if not where_path:
        return ""
    if where_path.startswith("/admin/"):
        origin = (admin or host).removesuffix("/").removesuffix("/admin")
        return f"{origin}{where_path}"
    return f"{host}{where_path}"


def deep_link(f: dict, host: str, admin: str = "") -> str:
    """Published-article URL with a scroll-to-text fragment on the link's anchor text.

    Opens the article scrolled to (and highlighting) the reference, which is the
    fastest way to find it. Falls back to the plain article URL when the reference
    is a block embed with no anchor text.

    Some `where_path`s are admin routes, not public ones (a narrative chart's editor).
    Those must resolve against the admin origin — the public site does not serve
    `/admin/...`, so prefixing them with `host` yields a link that 404s.
    """
    base = admin_url(f["where_path"], host, admin)
    anchor = (f.get("text") or "").strip()
    if not anchor:
        return base
    # Text fragments need parentheses literal and hyphens percent-encoded (see
    # apps/wizard/app_pages/chart_diff/citations.py:create_text_fragment_url).
    encoded = quote(anchor[:200], safe="()").replace("-", "%2D")
    return f"{base}#:~:text={encoded}"


def admin_base() -> str:
    """Admin root for whichever environment OWID_ENV resolves to.

    Staging hosts carry a tailscale suffix that is noise in a link handed to a human
    (and the short form resolves fine), so strip it.
    """
    admin = (OWID_ENV.admin_site or "https://admin.owid.io/admin").rstrip("/")
    return TAILSCALE_SUFFIX_RE.sub("", admin)


def add_admin_urls(findings: list[dict]) -> None:
    """Every chart gets an edit link, in the environment being audited.

    A reference is only actionable if you can open the thing to change it — for a chart
    that is the admin editor, not the public page.
    """
    admin = admin_base()
    for f in findings:
        if f["surface"] == "featured metric":
            # The editable object is the slot, not the chart it names — and the swap is done
            # on one page for every row. Checked before the subject_type fallbacks below,
            # which would otherwise send a chart's featured-metric row to the chart editor.
            f["admin_url"] = f"{admin}/featured-metrics"
        elif f["surface"] == "narrative chart" and f["surface_id"]:
            f["admin_url"] = f"{admin}/narrative-charts/{f['surface_id']}/edit"
        elif f["surface"] in ("chart", "data page FAQ") and f["surface_id"]:
            f["admin_url"] = f"{admin}/charts/{f['surface_id']}/edit"
        elif f["subject_type"] == "narrative chart" and f["subject_id"]:
            # An article placing a narrative chart: the editable object is the narrative
            # chart, so `subject_id` is its id, not a chart's.
            f["admin_url"] = f"{admin}/narrative-charts/{f['subject_id']}/edit"
        elif f["subject_type"] == "chart" and f["subject_id"]:
            # The row is a reference *to* a chart (article, explorer, static viz…).
            f["admin_url"] = f"{admin}/charts/{f['subject_id']}/edit"


def add_preview_urls(findings: list[dict], host: str) -> None:
    """The referenced view itself, as the reader sees it.

    For an article reference that is the chart plus the reference's own params; for an
    MDIM view it is the MDIM at that view's dimensions. This is what makes a row
    judgeable — the slug alone doesn't tell you which view is in play.
    """
    for f in findings:
        qs = f"?{f['query_string'].lstrip('?')}" if f["query_string"] else ""
        if f["surface"] == "mdim view":
            mdim_slug = f["where"].split(":", 1)[0]
            f["preview_url"] = f"{host}/grapher/{mdim_slug}{qs}"
        elif f["surface"] == "explorer view":
            f["preview_url"] = f"{host}/explorers/{f['where'].split(':', 1)[0]}{qs}"
        elif f["surface"] == "explorer":
            f["preview_url"] = f"{host}/explorers/{f['where']}"
        elif f["subject_type"] == "chart":
            f["preview_url"] = f"{host}/grapher/{f['subject']}{qs}"
        elif f["subject_type"] == "mdim":
            # A direct --mdim sweep: the reference points at the MDIM page itself, and
            # the reference's own params say which of its views the reader lands on.
            f["preview_url"] = f"{host}/grapher/{f['subject']}{qs}"
        elif f["subject_type"] == "explorer":
            f["preview_url"] = f"{host}/explorers/{f['subject']}{qs}"
        elif f["surface"] in ("chart", "data page FAQ") and f["where_path"]:
            f["preview_url"] = f"{host}{f['where_path']}{qs}"


def label_indicator_subjects(findings: list[dict]) -> None:
    """Replace bare variable ids with the indicator's name, so a reader can tell them apart."""
    ids = {f["subject_id"] for f in findings if f["subject_type"] == "indicator" and f["subject_id"]}
    if not ids:
        return
    df = OWID_ENV.read_sql("SELECT id, name FROM variables WHERE id IN %(i)s", params={"i": tuple(ids)})
    names = {int(r["id"]): r["name"] for r in df.to_dict("records") if r["name"]}
    for f in findings:
        if f["subject_type"] == "indicator" and f["subject_id"] in names:
            f["subject_label"] = f"{names[f['subject_id']]} ({f['subject_id']})"


def is_all_charts(f: dict) -> bool:
    """An entry in a topic page's auto-generated 'All charts' index.

    Not authored in the doc: the block lists every chart carrying the page's tag, so it
    updates itself and a retired chart simply drops out. There is nothing to edit and
    nothing that breaks, which makes these rows noise in a 'what must I update' audit.
    """
    return (f.get("context") or "").startswith("all-charts")


def search_hint(f: dict) -> str:
    """What to search for inside the Google Doc to land on this reference.

    A prose hyperlink has visible anchor text, so that phrase is the search term. A
    block embed has none — the doc holds a bare grapher URL — so the slug is. Use the
    slug exactly as recorded: `posts_gdocs_links.target` keeps what the author typed,
    which may be an old slug, and that is what is actually in the document. A
    narrative-chart placement's `{.narrative-chart}` block spells out the name, so for
    those the name is the search term.
    """
    # The cell holds the search string and nothing else, so it can be copied straight
    # into the doc's find box. What each variant means is in the legend under the table.
    anchor = (f.get("text") or "").strip()
    if anchor:
        safe = cell(anchor, 55).replace("`", "'")
        return f"`{safe}`"
    if f["subject_type"] in ("chart", "narrative chart", "image"):
        return f"`{cell(f['subject'], 55)}`"
    return "—"


def cell(value: str, limit: int = 70) -> str:
    """Table-safe cell: escape pipes and newlines, truncate runaway text."""
    text = " ".join(str(value or "").split()).replace("|", "\\|")
    return (text[: limit - 1] + "…") if len(text) > limit else text


# The surfaces this sweep structurally cannot see. They are stated in the report itself
# rather than only in SKILL.md, because the report is what gets handed on: a reader who
# never opens the skill would otherwise read a short table — or an empty one — as a
# complete blast radius. Keep in step with the "Known gaps" section of SKILL.md.
NOT_SEARCHED = [
    "Non-ETL explorers whose config lives in the `explorers` TSV, and legacy CSV-backed "
    "explorers (`data://explorers/…`, e.g. the poverty explorer): their views and selections "
    "live outside grapher's config tables, so no query here can reach them.",
    "`linkType='url'` article rows pointing at `archive.ourworldindata.org`, dropped as frozen by design.",
    "Indicator-level `presentation.grapher_config`, which lives in garden/grapher `.meta.yml` "
    "rather than the DB — invisible here, and it fans out to every thin MDIM/explorer view that "
    "inherits it. Needs a repo grep.",
    "Data insights that record the reference somewhere other than `grapher-url` or `narrative-chart`.",
    "Charts nested inside article layout containers, which may produce no `posts_gdocs_links` row at all.",
]


def write_markdown(findings: list[dict], path: str, host: str, admin: str, caveats: list[str] | None = None) -> None:
    """Human-readable report: one table per surface, with links to open each reference.

    `caveats` are the coverage limits of *this particular run* (a subject that did not
    resolve, a hop that was not requested); `NOT_SEARCHED` holds the ones that always apply.
    """
    by_kind: dict[str, list[dict]] = defaultdict(list)
    for f in findings:
        by_kind[f["kind"]].append(f)

    lines = [
        "# What references these objects",
        "",
        f"{len(findings)} reference(s). Grouped by how the surface holds the object, "
        "because that decides whether a redirect or rename covers it.",
        "",
    ]
    for kind, blurb in [
        (EMBED, "Shows the object inside another page. Swap these by hand: a redirect changes them unreviewed, or not at all."),
        (RENDER, "Resolves and draws the object; changing it changes what readers see."),
        (LINK, "Hyperlinks. A redirect covers them, but the href is worth updating."),
    ]:
        group = by_kind.get(kind)
        if not group:
            continue
        lines += [f"## {kind} ({len(group)})", "", blurb, ""]
        by_surface: dict[str, list[dict]] = defaultdict(list)
        for f in group:
            by_surface[f["surface"]].append(f)
        for surface in sorted(by_surface):
            rows = by_surface[surface]
            lines += [f"### {surface} ({len(rows)})", ""]
            if surface in GDOC_RENDERED_SURFACES:
                subject_col = (
                    "Narrative chart"
                    if surface == "gdoc (narrative chart)"
                    else "Image"
                    if rows[0]["subject_type"] == "image"
                    else "Chart"
                )
                lines += [
                    f"| {subject_col} | Article | Open | Find in the doc |",
                    "|---|---|---|---|",
                ]
                for f in rows:
                    draft = "" if f["published"] else " ⚠️draft"
                    # The page type (article / topic-page / data-insight) changes who owns
                    # the fix; the block type does not, and `kind` already implies it.
                    ptype = f["context"].split("(")[-1].rstrip(")") if "(" in f["context"] else ""
                    page_type = f" _{ptype}_" if ptype else ""
                    if surface == "gdoc fragment":
                        # Which FAQ holds the image, and whether a live data page shows it.
                        page_type += f" · {cell(f['context'].rpartition(' (')[0], 90)}"
                    preview = f" · [👁 preview]({gdoc_preview_url(f, admin)})" if f["surface_id"] else ""
                    # A fragment has no page of its own; its data pages are listed separately.
                    page = f" · [🔗 page]({deep_link(f, host, admin)})" if f["where_path"] else ""
                    links = f"[📄 doc]({doc_url(f)}){preview}{page}"
                    if f["admin_url"]:
                        # A placement row's editor opens the narrative chart, not a chart —
                        # same mislabel `build_reference_handoff.open_links` already avoids.
                        editor = "✎ narrative admin" if f["subject_type"] == "narrative chart" else "✎ chart admin"
                        links += f" · [{editor}]({f['admin_url']})"
                    subject = (
                        f"[`{cell(f['subject_label'], 44)}`]({f['preview_url']})"
                        if f["preview_url"]
                        else f"`{cell(f['subject_label'], 44)}`"
                    )
                    find = search_hint(f)
                    lines.append(f"| {subject} | {cell(f['where'], 44)}{page_type}{draft} | {links} | {find} |")
            else:
                lines += ["| Subject | Where | Context | Open |", "|---|---|---|---|"]
                for f in rows:
                    draft = "" if f["published"] else " ⚠️draft"
                    link = f"[🔗 open]({admin_url(f['where_path'], host, admin)})" if f["where_path"] else "—"
                    lines.append(
                        f"| {cell(f['subject_label'], 44)} | {cell(f['where'], 72)}{draft} | "
                        f"{cell(f['context'], 44)} | "
                        f"{'[✎ admin](' + f['admin_url'] + ') · ' if f['admin_url'] else ''}"
                        f"{'[👁 view](' + f['preview_url'] + ')' if f['preview_url'] else link} |"
                    )
            lines.append("")
    lines += [
        "---",
        "",
        "The **chart name links to the view as that reference renders it** (its own params applied). "
        "📄 opens the Google Doc to edit · 🔗 opens the published page scrolled to the reference · "
        "👁 opens the article in the admin previewer (works for unpublished drafts too). "
        "**Find in the doc** is a copy-paste search string for the Google Doc: the link text "
        "for a prose hyperlink, or the chart slug for a block embed (the doc holds a bare "
        "grapher URL there — and the slug is stored as the author typed it, so it matches "
        "even when the doc still uses an old one). A `—` means there is nothing to search "
        "for.",
        "",
        "## Not searched",
        "",
        "This section is the report's coverage boundary. The count above is what the sweep "
        "*found*, not everything that exists — nothing below was checked, so a short or empty "
        "table is not by itself a clean result.",
        "",
    ]
    # A surface that failed open — an absent legacy table, a subject that did not resolve —
    # is the sharpest caveat there is, because it is the one the reader has no other way of
    # knowing about. It leads.
    for note in COVERAGE_GAPS:
        lines.append(f"- **NOT SWEPT in this run:** {note}")
    for note in caveats or []:
        lines.append(f"- **This run:** {note}")
    lines += [f"- {note}" for note in NOT_SEARCHED]
    lines.append("")
    Path(path).write_text("\n".join(lines))


def main() -> int:
    global OWID_ENV
    ap = argparse.ArgumentParser(description="Find every surface that references a chart, indicator, MDIM or explorer.")
    ap.add_argument("--chart-ids", help="comma-separated chart ids")
    ap.add_argument("--chart-slugs", help="comma-separated chart slugs")
    ap.add_argument("--variable-ids", help="comma-separated variable ids")
    ap.add_argument("--dataset-id", type=int, help="all variables of this dataset")
    ap.add_argument("--mdim", action="append", default=[], help="MDIM slug or catalogPath (repeatable)")
    ap.add_argument("--explorer", action="append", default=[], help="explorer slug (repeatable)")
    ap.add_argument("--image-filenames", help="comma-separated filenames of images in the admin library")
    ap.add_argument("--include-all-charts", action="store_true",
                    help="keep topic pages' auto-generated 'All charts' entries (excluded by default)")  # fmt: skip
    ap.add_argument("--transitive", action="store_true",
                    help="indicator subjects only: also sweep the articles referencing the charts found")  # fmt: skip
    ap.add_argument("--text-mentions", nargs="?", const="", metavar="TERMS",
                    help="indicator subjects only: also list documents that write about the topic without linking it")  # fmt: skip
    ap.add_argument("--mentions-json", dest="mentions_out", help="write the text mentions as JSON to this path")
    ap.add_argument("--json", dest="json_out", help="write findings as JSON to this path")
    ap.add_argument("--csv", dest="csv_out", help="write findings as CSV to this path")
    ap.add_argument("--markdown", dest="md_out",
                    help="write a human-readable report (Google Doc links + scroll-to-reference links)")  # fmt: skip
    ap.add_argument("--gaps-json", dest="gaps_out",
                    help="write the surfaces this run could not sweep as JSON to this path")  # fmt: skip
    ap.add_argument("--host", default=None, help="site for links (default: the DB environment's site)")
    ap.add_argument("--datasette", action="store_true",
                    help="read production from the internal Datasette (Tailscale, no DB credentials) instead of OWID_ENV")  # fmt: skip
    args = ap.parse_args()
    if args.datasette:
        OWID_ENV = DatasetteEnv()  # type: ignore[assignment]

    def ints(value: str | None) -> list[int]:
        return [int(x) for x in value.split(",") if x.strip()] if value else []

    def strs(value: str | None) -> list[str]:
        return [x.strip() for x in value.split(",") if x.strip()] if value else []

    chart_ids, chart_slugs = ints(args.chart_ids), strs(args.chart_slugs)
    variable_ids = resolve_variable_ids(ints(args.variable_ids), args.dataset_id)
    image_filenames = strs(args.image_filenames)
    if not any([chart_ids, chart_slugs, variable_ids, args.mdim, args.explorer, image_filenames]):
        raise SystemExit("Give at least one subject: --chart-ids / --chart-slugs / --variable-ids / "
                         "--dataset-id / --mdim / --explorer / --image-filenames")  # fmt: skip

    print(f"grapher DB: {OWID_ENV.name}")
    findings: list[dict] = []
    # Coverage limits specific to this invocation, carried into the report so it can never
    # present a partial sweep as a full one.
    caveats: list[str] = []
    if args.datasette:
        caveats.append(
            "Read from the internal Datasette's copy of production: it holds published charts only and can lag "
            "production by a few days, so a reference added or a chart published since then is not in this report."
        )

    by_slug = resolve_chart_subjects(chart_ids, chart_slugs)
    if (chart_ids or chart_slugs) and not by_slug:
        print("chart subjects: NONE of the requested charts resolved — no chart surface was swept.")
    if by_slug:
        print(f"chart subjects: {len({v['id'] for v in by_slug.values()})} chart(s), {len(by_slug)} slug(s) incl. old")
        findings += sweep_gdoc_links(by_slug)
        findings += sweep_gdoc_url_links(by_slug)
        findings += sweep_explorer_charts(by_slug)
        findings += sweep_narrative_charts_of_charts(by_slug)
        findings += sweep_data_insights(by_slug)
        findings += sweep_static_viz(by_slug)
        findings += sweep_key_charts(by_slug)
        # Keyed on every slug that reaches the chart, current and old alike: a featured metric
        # added before a rename still holds the old one, and it is matched literally.
        findings += sweep_featured_metrics("chart", {f"/grapher/{s}": (s, v["id"]) for s, v in by_slug.items()})

    if variable_ids:
        print(f"indicator subjects: {len(variable_ids)} variable(s)")
        chart_hits = sweep_charts_of_indicators(variable_ids)
        mdim_hits = sweep_mdim_views_of_indicators(variable_ids)
        findings += chart_hits
        findings += mdim_hits
        explorer_hits = sweep_explorer_views_of_indicators(variable_ids)
        findings += explorer_hits
        if args.transitive:
            # Slugless drafts have no URL, so nothing can reference them by slug. The hop below
            # skips them, including its by-id narrative-chart sweep, so record that as a gap.
            slugless = sorted({f["surface_id"] for f in chart_hits if not f["where_path"]})
            if slugless:
                gap(f"{len(slugless)} chart(s) rendering these indicators have no slug, so the transitive "
                    f"hop did NOT sweep their articles, data insights, narrative charts or featured "
                    f"metrics: chart id(s) {slugless}")  # fmt: skip
            hop = resolve_chart_subjects([], sorted({f["where"] for f in chart_hits if f["where_path"]}))
            if hop:
                print(f"  transitive: sweeping articles for {len(hop)} chart slug(s)")
                findings += sweep_gdoc_links(hop)
                # Raw-URL links are a separate table scan from the typed ones, and an
                # article pinning `country=`/`time=` in a bare URL is exactly what the
                # downstream audits look for — sweep both hops, not just the typed one.
                findings += sweep_gdoc_url_links(hop)
                findings += sweep_data_insights(hop)
                findings += sweep_narrative_charts_of_charts(hop)
                # A chart rendering one of these indicators can also hold a featured-metric
                # slot, which no other hop reaches.
                findings += sweep_featured_metrics("chart", {f"/grapher/{s}": (s, v["id"]) for s, v in hop.items()})
            # A narrative chart can hang off an MDIM view instead of a chart, so the
            # chart hop alone leaves those configs unaudited.
            findings += sweep_narrative_charts_of_mdim_views(mdim_hits)
            # An article can also link straight at the MDIM or explorer page whose views
            # render these indicators, naming no chart at all. The chart hop above cannot
            # see those, so sweep each distinct container for its own article references.
            # Only the article surfaces are kept: the narrative-chart and redirect rows
            # `sweep_mdim_subject` also returns are already emitted above, and re-adding
            # them here would double-count them.
            findings += sweep_containers_for_articles(mdim_hits, explorer_hits)
        else:
            caveats.append(
                "`--transitive` was not passed, so no article, data-insight, narrative-chart or "
                "featured-metric surface was swept for the indicator subjects — only the charts, "
                "MDIM views and explorer views that render them directly."
            )

    # `--transitive` only has a second hop to make from an indicator. Passing it with just an
    # MDIM or explorer subject would otherwise look like it widened the sweep when it did not.
    if args.transitive and not variable_ids and (args.mdim or args.explorer):
        print("  note: --transitive applies to indicator subjects only; it added nothing to this run.")

    for mdim in args.mdim:
        findings += sweep_mdim_subject(mdim)
    for explorer in args.explorer:
        findings += sweep_explorer_subject(explorer)
    resolved_images = resolve_image_filenames(image_filenames) if image_filenames else []
    if resolved_images:
        print(f"image subjects: {len(resolved_images)} of {len(image_filenames)} filename(s) resolved")
        image_rows = sweep_images(resolved_images)
        findings += image_rows
        findings += sweep_fragment_data_pages(image_rows)
        caveats.append(
            "Images are found where a gdoc places them from the library (`posts_gdocs_x_images`). An image "
            "reached by a hard-coded URL, or set in a chart or explorer config, is not searched."
        )

    all_charts = [f for f in findings if is_all_charts(f)]
    if all_charts and not args.include_all_charts:
        findings = [f for f in findings if not is_all_charts(f)]
        pages = sorted({f["where"] for f in all_charts})
        print(f"excluded {len(all_charts)} 'All charts' index entries on {pages} "
              "(auto-generated from the page's tags — nothing to edit; --include-all-charts to keep)")  # fmt: skip
        caveats.append(
            f"{len(all_charts)} auto-generated 'All charts' index entries on {', '.join(pages)} were "
            "excluded from the tables below (`--include-all-charts` keeps them)."
        )

    # After the 'All charts' exclusion, so a narrative chart dropped from the run cannot leave
    # its article placements behind, and before the enrichment passes so the new rows get the
    # same admin/preview links as every other row.
    findings += sweep_articles_placing_narrative_charts(findings)

    mentions: list[dict] = []
    if variable_ids:
        if args.text_mentions is None:
            gap("documents that state this data's figures without linking a chart (a number in a sentence, a static "
                "image) were NOT searched: pass --text-mentions")  # fmt: skip
        else:
            terms = topic_names(findings) + strs(args.text_mentions)
            mentions = sweep_text_mentions(terms, {str(f["surface_id"]) for f in findings})
            gap("documents that state this data's figures without linking a chart are found by their words only, so one "
                f"that uses none of these is missed: {', '.join(terms) or 'no term to search'}")  # fmt: skip

    label_indicator_subjects(findings)
    add_admin_urls(findings)
    add_preview_urls(findings, (args.host or OWID_ENV.site or "https://ourworldindata.org").rstrip("/"))

    order = {EMBED: 0, RENDER: 1, LINK: 2}
    # Coerce every sort key to str: any surface field can be NULL in the DB, and a
    # None here would abort the whole run at the very end.
    findings.sort(key=lambda f: (order[f["kind"]], str(f["surface"]), str(f["subject"]), str(f["where"] or "")))
    summarize(findings)

    if args.json_out:
        Path(args.json_out).write_text(json.dumps(findings, indent=2) + "\n")
        print(f"\n-> {args.json_out}")
    if args.csv_out:
        with open(args.csv_out, "w", newline="") as f:
            # Helper keys a row carries for later sweeps (a static-viz block's `static_viz`) stay out of the CSV.
            w = csv.DictWriter(f, fieldnames=COLUMNS, extrasaction="ignore")
            w.writeheader()
            w.writerows(findings)
        print(f"-> {args.csv_out}")
    if args.md_out:
        write_markdown(
            findings,
            args.md_out,
            (args.host or OWID_ENV.site or "https://ourworldindata.org").rstrip("/"),
            admin_base(),
            caveats,
        )
        if mentions:
            with open(args.md_out, "a") as f:
                f.write(mentions_markdown(mentions))
        print(f"-> {args.md_out}")
    if args.mentions_out:
        Path(args.mentions_out).write_text(json.dumps(mentions, indent=2, ensure_ascii=False) + "\n")
        print(f"-> {args.mentions_out}")
    if args.gaps_out:
        Path(args.gaps_out).write_text(json.dumps(COVERAGE_GAPS, indent=2) + "\n")
        print(f"-> {args.gaps_out}")
    if not any([args.json_out, args.csv_out, args.md_out]):
        print("\n(pass --json / --csv / --markdown to save the findings)")
    # Last thing on stdout, after the counts: a sweep that skipped a surface must not read
    # as a complete answer just because the summary above it looks tidy.
    if COVERAGE_GAPS:
        print(f"\n{len(COVERAGE_GAPS)} coverage gap(s) — this sweep is NOT complete:")
        for g in COVERAGE_GAPS:
            print(f"  - {g}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
