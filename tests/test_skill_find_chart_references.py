"""Guards for the `find-chart-references` skill script.

Nothing under `.claude/` is covered by CI: the pre-commit hook does not lint it and no
other test collects it. That gap is why three separate defects reached the branch by way
of a merge, each invisible to every check we ran:

  1. a `rec()` call left with 11 positional arguments against a 7-parameter signature;
  2. a sweep reading `r["queryString"]` from a SELECT that does not select that column;
  3. a slug filter (`target LIKE '%/grapher/%'`) that silently matched nothing, because
     the column stores bare slugs for typed links.

All three sit in code paths that match zero production rows today, so neither a live run
nor the reference-count canary could fail on them. The two static tests below encode the
checks that would have caught (1) and (2) at commit time; the behavioural test executes
the raw-URL branch — the one that has now hosted both — against synthetic rows.
"""

import ast
import importlib.util
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

RELATIVE = Path(".claude/skills/find-chart-references/scripts/find_references.py")


def _locate_script() -> Path:
    """Find the skill script by walking up from this file to the repo root.

    Resolved by search rather than a fixed `parent.parent` so the test keeps working from
    a git worktree, and so moving it between test directories cannot silently turn it into
    a skipped no-op.
    """
    for directory in [Path(__file__).resolve(), *Path(__file__).resolve().parents]:
        candidate = directory / RELATIVE
        if candidate.is_file():
            return candidate
    raise AssertionError(f"could not locate {RELATIVE} from {__file__}")


SCRIPT = _locate_script()

# `rec()` takes 7 positional parameters; everything after is keyword-only. A merge that
# grafts a call written against an older signature lands here.
REC_POSITIONAL_LIMIT = 7


@pytest.fixture(scope="module")
def mod():
    """The skill script, loaded by path (it is not an importable package)."""
    spec = importlib.util.spec_from_file_location("find_references", SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def tree():
    return ast.parse(SCRIPT.read_text())


def test_rec_calls_stay_within_the_positional_limit(tree):
    """A `rec()` call may not rely on positional arguments past the keyword-only marker."""
    offenders = [
        node.lineno
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and getattr(node.func, "id", "") == "rec"
        and len(node.args) > REC_POSITIONAL_LIMIT
    ]
    assert not offenders, (
        f"rec() calls at line(s) {offenders} pass more than {REC_POSITIONAL_LIMIT} positional "
        "arguments. The tail of rec() is keyword-only; passing positionally shifts values into "
        "the wrong parameters (this raised a TypeError once already)."
    )


def _select_output_names(sql: str) -> set[str]:
    """Column names a SELECT actually yields: the alias where there is one, else the column.

    Matching against the raw SQL text instead would let `pgl.queryString` appearing in a
    WHERE clause — or in a comment — vouch for a column the SELECT never returns, which is
    precisely the defect this guard exists to catch.
    """
    names: set[str] = set()
    for select in re.findall(r"SELECT\s+(.*?)\s+FROM\b", sql, re.IGNORECASE | re.DOTALL):
        depth, current = 0, ""
        for char in select + ",":
            if char == "," and depth == 0:
                item = current.strip()
                alias = re.search(r"\bAS\s+([A-Za-z_]\w*)\s*$", item, re.IGNORECASE)
                if alias:
                    names.add(alias.group(1))
                elif item:
                    names.add(item.split()[-1].split(".")[-1].strip("`"))
                current = ""
                continue
            depth += (char == "(") - (char == ")")
            current += char
    return names


def _sql_of_read_sql_call(node) -> str | None:
    """The SQL string of an `OWID_ENV.read_sql(...)` call, however its parts are spliced."""
    if not (isinstance(node, ast.Call) and getattr(node.func, "attr", "") == "read_sql"):
        return None
    return " ".join(
        part.value for part in ast.walk(node.args[0]) if isinstance(part, ast.Constant) and isinstance(part.value, str)
    )


def _dataframe_sources(fn) -> dict[str, str]:
    """`{dataframe variable -> its SQL}` for every read_sql assignment in this function."""
    frames = {}
    for node in ast.walk(fn):
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            sql = _sql_of_read_sql_call(node.value)
            if sql:
                frames[node.targets[0].id] = sql
    return frames


def _row_iterations(fn, frames: dict[str, str]):
    """Yield `(row variable, SQL)` for each iteration over one of those frames' records.

    Pairing every row variable with **its own** query is the point. Unioning a function's
    SELECTs would have declared the real defect harmless, because `sweep_mdim_subject`
    selects `queryString` in a different query than the one whose rows read it.
    """

    def frame_of(call):
        if isinstance(call, ast.Subscript):  # `df.to_dict("records")[0]`
            call = call.value
        if not (isinstance(call, ast.Call) and getattr(call.func, "attr", "") == "to_dict"):
            return None
        owner = getattr(call.func, "value", None)
        return frames.get(owner.id) if isinstance(owner, ast.Name) else None

    for node in ast.walk(fn):
        if isinstance(node, (ast.For, ast.comprehension)):
            sql = frame_of(node.iter)
            if sql and isinstance(node.target, ast.Name):
                body = node.body if isinstance(node, ast.For) else []
                yield node.target.id, sql, body or [node]
        elif isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            sql = frame_of(node.value)
            if sql:
                yield node.targets[0].id, sql, list(ast.walk(fn))


def test_every_column_access_is_selected(tree):
    """Each `r["col"]` must name a column that *that row's own* SELECT returns.

    A merge can graft a row-reading line into a loop whose query lacks the column. That
    raises KeyError only once the query returns a row, so on a branch nothing in production
    matches it stays silently broken — which is how it reached this file twice.
    """
    problems, checked = [], 0
    for fn in [n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)]:
        frames = _dataframe_sources(fn)
        for row_var, sql, scope in _row_iterations(fn, frames):
            selected = _select_output_names(sql)
            if "*" in selected:  # shape unknown — don't pretend to check it
                continue
            checked += 1
            keys = {
                node.slice.value
                for stmt in scope
                for node in ast.walk(stmt)
                if isinstance(node, ast.Subscript)
                and isinstance(node.slice, ast.Constant)
                and isinstance(node.slice.value, str)
                and isinstance(node.value, ast.Name)
                and node.value.id == row_var
            }
            problems += [f"{fn.name}/{row_var}: {k}" for k in sorted(keys - selected)]
    assert checked, "found no SQL row iterations to check — the matcher has drifted from the code"
    assert not problems, "column(s) read but never returned by that row's SELECT: " + ", ".join(problems)


def test_mdim_raw_url_branch_emits_a_reference(mod, monkeypatch):
    """An article pasting an MDIM's raw grapher URL must surface as a reference.

    No production row exercises this branch today, so it is only ever run here. It has
    hosted two crashes; both would have failed this test rather than waiting for the first
    article to paste such a URL.
    """

    def fake_read_sql(sql, params=None):
        if "multi_dim_data_pages" in sql:
            return pd.DataFrame([{"id": 42, "slug": "poverty-explorer", "catalogPath": "grapher/x"}])
        if "linkType = 'url'" in sql:
            return pd.DataFrame(
                [
                    {
                        "gdoc_id": "gdoc-1",
                        "post_slug": "an-article",
                        "post_type": "article",
                        "published": 1,
                        "target": "https://ourworldindata.org/grapher/poverty-explorer?tab=map#fragment",
                        "componentType": "chart",
                        "text": "see the data",
                    },
                    # A longer slug that merely starts with the subject must NOT match.
                    {
                        "gdoc_id": "gdoc-2",
                        "post_slug": "other",
                        "post_type": "article",
                        "published": 1,
                        "target": "https://ourworldindata.org/grapher/poverty-explorer-extended",
                        "componentType": "chart",
                        "text": "",
                    },
                ]
            )
        return pd.DataFrame()

    monkeypatch.setattr(mod.OWID_ENV, "read_sql", fake_read_sql)
    refs = [r for r in mod.sweep_mdim_subject("poverty-explorer") if r["surface"] == "gdoc (url link)"]

    assert len(refs) == 1, "the loose SQL prefilter must be re-checked on the path segment"
    ref = refs[0]
    assert ref["kind"] == mod.EMBED, "a non-span componentType is a block embed, not a hyperlink"
    assert ref["surface_id"] == "gdoc-1", "the article id is what makes the doc link resolvable"
    # The parameters select the view, so losing them collapses the reference to the base page;
    # the fragment is not a parameter and must not leak into the query string.
    assert ref["query_string"] == "tab=map"
    assert ref["where_path"] == "/an-article"


def test_link_only_data_insight_gets_its_data_insights_path(mod, monkeypatch):
    """A data insight reached through posts_gdocs_links must point at /data-insights/<slug>.

    Only insights holding the chart in front matter went through the data-insight sweep, so one
    that merely linked the chart came back with `/<slug>`, which 404s on the live site.
    """

    def fake_read_sql(sql, params=None):
        return pd.DataFrame(
            [
                {
                    "gdoc_id": "g1",
                    "post_slug": "an-insight",
                    "post_type": "data-insight",
                    "published": 1,
                    "target": "a-chart",
                    "queryString": "",
                    "componentType": "span-link",
                    "text": "this chart",
                },
                {
                    "gdoc_id": "g2",
                    "post_slug": "an-article",
                    "post_type": "article",
                    "published": 1,
                    "target": "a-chart",
                    "queryString": "",
                    "componentType": "chart",
                    "text": "",
                },
            ]
        )

    monkeypatch.setattr(mod.OWID_ENV, "read_sql", fake_read_sql)
    refs = mod.sweep_gdoc_links({"a-chart": {"id": 1}})
    paths = {r["where"]: r["where_path"] for r in refs}
    assert paths == {"an-insight": "/data-insights/an-insight", "an-article": "/an-article"}


def test_data_insight_placing_narrative_chart_in_front_matter_is_found(mod, monkeypatch):
    """A data insight naming a narrative chart in its front matter writes no posts_gdocs_links
    row, so the placement hop must read the front-matter key as well — once per placement.
    """

    def fake_read_sql(sql, params=None):
        if "posts_gdocs_links" in sql:
            return pd.DataFrame(
                [
                    {
                        "target": "nc-a",
                        "gdoc_id": "article-1",
                        "post_slug": "an-article",
                        "post_type": "article",
                        "published": 1,
                        "componentType": "narrative-chart",
                        "text": "",
                        "queryString": "",
                    }
                ]
            )
        return pd.DataFrame(
            [
                {"target": "nc-a", "gdoc_id": "di-1", "post_slug": "an-insight", "post_type": "data-insight", "published": 1, "queryString": ""},
                # Also linked through the table: must not be reported twice.
                {"target": "nc-a", "gdoc_id": "article-1", "post_slug": "an-article", "post_type": "article", "published": 1, "queryString": ""},
            ]
        )  # fmt: skip

    monkeypatch.setattr(mod.OWID_ENV, "read_sql", fake_read_sql)
    findings = [mod.rec("chart", "a-chart", 1, "narrative chart", mod.LINK, "nc-a", surface_id=348)]
    refs = mod.sweep_articles_placing_narrative_charts(findings)
    paths = sorted((r["where"], r["where_path"]) for r in refs)
    assert paths == [("an-article", "/an-article"), ("an-insight", "/data-insights/an-insight")]
    assert all(r["surface"] == "gdoc (narrative chart)" and r["subject"] == "nc-a" for r in refs)


def test_image_subject_reports_pages_fragments_and_their_data_pages(mod, monkeypatch):
    """An image is found in the gdocs that place it. A fragment has no page of its own, so the data
    pages showing its FAQ are listed instead, and a fragment that no FAQ uses says so.
    """

    def fake_read_sql(sql, params=None):
        params = params or {}
        if "posts_gdocs_x_images" in sql:
            return pd.DataFrame(
                [
                    {"image_id": 7, "filename": "old.png", "gdoc_id": "topic", "post_slug": "human-height", "post_type": "linear-topic-page", "published": 1, "featured": None, "body": '[{"type": "image", "filename": "old.png"}]'},
                    # Both the page's featured image and a body block: two placements, two edits.
                    {"image_id": 7, "filename": "old.png", "gdoc_id": "art", "post_slug": "an-article", "post_type": "article", "published": 1, "featured": "old.png", "body": '[{"type": "image", "filename": "old.png"}]'},
                    {"image_id": 7, "filename": "old.png", "gdoc_id": "faqs", "post_slug": "gcp-faqs", "post_type": "fragment", "published": 1, "featured": None, "body": "[]"},
                    {"image_id": 7, "filename": "old.png", "gdoc_id": "texts", "post_slug": "data-pages-texts", "post_type": "fragment", "published": 1, "featured": None, "body": '[{"type": "image", "filename": "old.png"}]'},
                ]
            )  # fmt: skip
        if "posts_gdocs_links" in sql:
            # A {.static-viz} block writes no image row, only a link to the static viz by name.
            assert params["n"] == ("a-static-viz",)
            return pd.DataFrame(
                [
                    {"name": "a-static-viz", "gdoc_id": "di", "post_slug": "a-data-insight", "post_type": "data-insight", "published": 1},
                    {"name": "a-static-viz", "gdoc_id": "vizfaqs", "post_slug": "viz-faqs", "post_type": "fragment", "published": 1},
                ]
            )  # fmt: skip
        if "static_viz" in sql:
            return pd.DataFrame([{"id": 3, "name": "a-static-viz", "filename": "old.png"}])
        if "parsedFaqs" in sql:
            # "other" holds a file whose name merely contains the subject's: it must not match.
            faqs = (
                '{"stunting": {"content": [{"type": "image", "filename": "new.png", "smallFilename": "old.png"}]},'
                ' "other": {"content": [{"type": "image", "filename": "world-old.png"}]}}'
                if params["g"] == "faqs"
                # A FAQ showing the static viz names the viz, never its image file.
                else '{"measurement": {"content": [{"type": "static-viz", "name": "a-static-viz"}]}}'
                if params["g"] == "vizfaqs"
                else "{}"
            )
            return pd.DataFrame([{"faqs": faqs}])
        if "posts_gdocs_variables_faqs" in sql:
            # Live state: publishedAt survives an unpublish.
            assert "c.published" in sql and "publishedAt" not in sql
            if params["fr"] == ("measurement",):
                return pd.DataFrame([{"fragmentId": "measurement", "slug": "height-measured", "chart_id": 43}])
            assert params["fr"] == ("stunting",)
            return pd.DataFrame([{"fragmentId": "stunting", "slug": "share-stunted", "chart_id": 42}])
        raise AssertionError(sql)

    monkeypatch.setattr(mod.OWID_ENV, "read_sql", fake_read_sql)
    rows = mod.sweep_images(["old.png"])
    hops = mod.sweep_fragment_data_pages(rows)
    by_where = {r["where"]: r for r in rows + hops}
    assert by_where["human-height"]["where_path"] == "/human-height"
    assert by_where["gcp-faqs"]["surface"] == "gdoc fragment" and by_where["gcp-faqs"]["where_path"] == ""
    assert "FAQ stunting" in by_where["gcp-faqs"]["context"]
    assert "in no FAQ entry" in by_where["data-pages-texts"]["context"]
    assert by_where["data-pages-texts"]["context"].endswith("(fragment)")
    assert by_where["share-stunted"]["surface"] == "data page FAQ"
    assert by_where["share-stunted"]["where_path"] == "/grapher/share-stunted"
    assert by_where["a-static-viz"]["where_path"] == "/admin/static-viz/3/edit"
    assert by_where["a-data-insight"]["where_path"] == "/data-insights/a-data-insight"
    assert by_where["a-data-insight"]["context"] == "static-viz block a-static-viz (data-insight)"
    assert "FAQ measurement" in by_where["viz-faqs"]["context"]
    assert by_where["height-measured"]["surface"] == "data page FAQ"
    article = sorted(r["context"] for r in rows if r["where"] == "an-article")
    assert article == ["featured image (article)", "image block (article)"]


def test_unresolved_image_filename_is_a_coverage_gap(mod, monkeypatch):
    """A filename absent from the library must be reported as unswept, not as an unused image."""
    monkeypatch.setattr(mod.OWID_ENV, "read_sql", lambda sql, params=None: pd.DataFrame({"filename": ["real.png"]}))
    monkeypatch.setattr(mod, "COVERAGE_GAPS", [])
    assert mod.resolve_image_filenames(["real.png", "typo.png"]) == ["real.png"]
    assert len(mod.COVERAGE_GAPS) == 1 and "typo.png" in mod.COVERAGE_GAPS[0]


def test_slugless_chart_is_labelled_by_id_and_is_a_transitive_gap(mod, monkeypatch):
    """A draft chart with no slug must not leak NaN into `where`, and the transitive hop must
    report it as unswept rather than crash sorting it next to real slugs.

    A NULL slug arrives as NaN, not None, once the column also holds strings, and NaN is truthy.
    """
    charts = pd.DataFrame(
        [
            {"variableId": 1, "chart_id": 10, "config_id": "c10", "slug": "a-chart", "published": 1, "inheritance": 1},
            {"variableId": 1, "chart_id": 11, "config_id": "c11", "slug": float("nan"), "published": 0, "inheritance": 0},
        ]
    )  # fmt: skip

    def fake_read_sql(sql, params=None):
        if "chart_dimensions" in sql:
            return charts
        if "SELECT c.id, cc.slug" in sql:
            assert (params or {})["slugs"] == ("a-chart",)
            return pd.DataFrame([{"id": 10, "slug": "a-chart"}])
        return pd.DataFrame()

    monkeypatch.setattr(mod.OWID_ENV, "read_sql", fake_read_sql)
    for name in [n for n in dir(mod) if n.startswith("sweep_") and n != "sweep_charts_of_indicators"]:
        monkeypatch.setattr(mod, name, lambda *a, **k: [])
    monkeypatch.setattr(mod, "resolve_variable_ids", lambda ids, dataset_id: [1])
    monkeypatch.setattr(mod, "COVERAGE_GAPS", [])
    monkeypatch.setattr("sys.argv", ["find_references.py", "--variable-ids", "1", "--transitive"])

    hits = mod.sweep_charts_of_indicators([1])
    draft = next(h for h in hits if h["surface_id"] == 11)
    assert draft["where"] == "(chart 11, no slug)" and draft["where_path"] == ""

    assert mod.main() == 0
    assert len(mod.COVERAGE_GAPS) == 2 and "chart id(s) [11]" in mod.COVERAGE_GAPS[0]
    # A document that links no chart can't be found by following links, so the run says it wasn't looked for.
    assert "--text-mentions" in mod.COVERAGE_GAPS[1]


def test_data_insight_slug_is_cut_from_its_grapher_url(mod, monkeypatch):
    """The slug comes from the last `/grapher/` segment up to the query string, matched exactly."""
    rows = [
        {"gdoc_id": "g1", "post_slug": "one", "published": 1, "grapher_url": "https://ourworldindata.org/grapher/a-chart?tab=map"},
        {"gdoc_id": "g2", "post_slug": "two", "published": 1, "grapher_url": "https://ourworldindata.org/grapher/a-chart-2"},
    ]  # fmt: skip
    monkeypatch.setattr(mod.OWID_ENV, "read_sql", lambda sql, params=None: pd.DataFrame(rows))
    refs = mod.sweep_data_insights({"a-chart": {"id": 1}})
    assert [(r["where"], r["subject"], r["query_string"]) for r in refs] == [("one", "a-chart", "tab=map")]


def test_datasette_env_fills_params_and_translates_the_published_column(mod, monkeypatch):
    """Params are inlined as quoted literals, and MySQL's `c.published` becomes the copy's `c.isPublished`."""
    env = mod.DatasetteEnv()
    seen = []
    monkeypatch.setattr(mod, "read_owid_datasette", lambda sql: seen.append(sql) or pd.DataFrame())
    env.read_sql(
        "SELECT 1 FROM charts c WHERE c.published AND cc.slug IN %(s)s AND c.id = %(i)s",
        params={"s": ("it's", "b"), "i": np.int64(3)},
    )
    assert seen == ["SELECT 1 FROM charts c WHERE c.isPublished AND cc.slug IN ('it''s', 'b') AND c.id = 3"]


def test_datasette_env_sends_a_long_list_in_chunks(mod, monkeypatch):
    """A list too long for one GET URL is split into queries that each stay under the limit, and their rows combined."""
    env = mod.DatasetteEnv()
    seen = []
    monkeypatch.setattr(mod, "read_owid_datasette", lambda sql: seen.append(sql) or pd.DataFrame({"n": [len(seen)]}))
    slugs = tuple(f"a-fairly-long-chart-slug-{i}" for i in range(300))
    df = env.read_sql("SELECT 1 FROM t WHERE x = %(y)s AND (a IN %(s)s OR b IN %(s)s)", params={"s": slugs, "y": "z"})
    assert len(seen) > 1 and df["n"].tolist() == list(range(1, len(seen) + 1))
    assert all(len(sql) < 2 * env.MAX_LIST_CHARS + 100 and "x = 'z'" in sql for sql in seen)
    assert sorted(s for sql in seen for s in re.findall(r"'(a-fairly[^']*)'", sql)) == sorted(slugs * 2)


def test_datasette_env_reports_a_missing_table_as_one_coverage_gap(mod, monkeypatch):
    """A table the copy lacks returns no rows and records one gap, without querying Datasette."""
    env = mod.DatasetteEnv()
    monkeypatch.setattr(mod, "read_owid_datasette", lambda sql: pytest.fail(f"queried Datasette: {sql}"))
    monkeypatch.setattr(mod, "COVERAGE_GAPS", [])
    for _ in range(2):
        assert env.read_sql("SELECT sv.id FROM static_viz sv WHERE sv.grapherSlug IN %(s)s", params={"s": ("a",)}).empty
    assert len(mod.COVERAGE_GAPS) == 1 and "`static_viz`" in mod.COVERAGE_GAPS[0]


def test_text_mentions_find_the_article_that_links_no_chart(mod, monkeypatch):
    paragraph = lambda *texts: [{"spanType": "span-simple-text", "text": t} for t in texts]  # noqa: E731
    docs = [
        {"gdoc_id": "linked", "slug": "a", "type": "article", "published": 1,
         "content": {"body": [{"type": "text", "value": paragraph("Foreign aid reached $5 billion.")}]}},
        {"gdoc_id": "typed", "slug": "b", "type": "article", "published": 1,
         "content": {"title": "Who gives?", "body": [{"type": "callout", "text": [{"value": paragraph(
             "One country was the largest foreign ", "aid donor. It gave $62 billion.")}]}]}},
        {"gdoc_id": "no-figure", "slug": "c", "type": "article", "published": 1,
         "content": {"body": [{"type": "text", "value": paragraph("Foreign aid matters.")}]}},
    ]  # fmt: skip
    env = type("Env", (), {"read_sql": lambda self, sql, params=None: pd.DataFrame(docs)})()
    monkeypatch.setattr(mod, "OWID_ENV", env)
    found = mod.sweep_text_mentions(["Foreign Aid"], {"linked"})
    assert [m["surface_id"] for m in found] == ["typed"]
    # The figure sits in the sentence after the one that names the topic.
    assert found[0]["sentences"] == ["It gave $62 billion."]
    assert mod.sweep_text_mentions([], set()) == []


def test_embed_url_hides_the_controls_and_keeps_the_view():
    spec = importlib.util.spec_from_file_location("reference_report", SCRIPT.with_name("reference_report.py"))
    assert spec and spec.loader
    report = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(report)
    url = "https://ourworldindata.org/grapher/poverty?hideControls=false&country=China+%28rural%29~IND&indicator=a"
    assert report.embed_url(url) == (
        "https://ourworldindata.org/grapher/poverty?country=China+%28rural%29~IND&indicator=a&hideControls=true"
    )
    # A profile template's `$entityCode` must stay unencoded, or it is never replaced.
    assert report.embed_url("https://ourworldindata.org/grapher/x?country=$entityCode").endswith(
        "country=$entityCode&hideControls=true"
    )
