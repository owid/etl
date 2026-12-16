import datetime as dt

import numpy as np
import pandas as pd

from apps.related_charts.cli import SHOWN_CARDS, apply_order, compute_recommendations, ranking_version, shuffle_order


def _recommendations(n_charts: int = 3, per_chart: int = 6) -> pd.DataFrame:
    rows = [
        {"chartId": c, "relatedChartId": 100 * c + r, "coview_rank": r, "score": 1.0 / r}
        for c in range(1, n_charts + 1)
        for r in range(1, per_chart + 1)
    ]
    return pd.DataFrame(rows)


def test_shuffle_keeps_the_top_cards_and_only_reorders_them():
    df = _recommendations(n_charts=50)
    df["rankingScore"] = shuffle_order(df, np.random.default_rng(0))

    for _, page in df.groupby("chartId"):
        shown = page.sort_values("rankingScore", ascending=False).head(SHOWN_CARDS)
        # The same cards as the co-view order, in some order...
        assert set(shown["coview_rank"]) == set(range(1, SHOWN_CARDS + 1))
        # ...with distinct scores, so the site's ORDER BY rankingScore DESC is unambiguous,
        assert page["rankingScore"].is_unique
        # and the cards below the shown ones keep their co-view order underneath.
        assert page.loc[page["coview_rank"] > SHOWN_CARDS, "rankingScore"].max() < 1

    # Pages get independent permutations, not one order applied everywhere.
    orders = {
        tuple(page.sort_values("rankingScore", ascending=False)["coview_rank"].head(SHOWN_CARDS))
        for _, page in df.groupby("chartId")
    }
    assert len(orders) > 10


def test_pages_with_fewer_cards_than_shown_are_shuffled_too():
    df = _recommendations(n_charts=1, per_chart=3)
    df["rankingScore"] = shuffle_order(df, np.random.default_rng(1))
    assert sorted(df["rankingScore"]) == [SHOWN_CARDS - 2, SHOWN_CARDS - 1, SHOWN_CARDS]


def test_the_same_version_gives_the_same_order():
    df = _recommendations(n_charts=20)
    a = apply_order(df, "shuffle", "shuffle-20261216")
    b = apply_order(df, "shuffle", "shuffle-20261216")
    c = apply_order(df, "shuffle", "shuffle-20261217")
    pd.testing.assert_series_equal(a["rankingScore"], b["rankingScore"])
    assert not a["rankingScore"].equals(c["rankingScore"])
    assert (a["rankingVersion"] == "shuffle-20261216").all()


def test_coviews_order_leaves_the_ranking_columns_empty():
    out = apply_order(_recommendations(), "coviews", None)
    assert out["rankingScore"].isnull().all()
    assert out["rankingVersion"].isnull().all()


def test_a_version_is_never_reused():
    day = dt.date(2026, 12, 16)
    assert ranking_version(day, set()) == "shuffle-20261216"
    assert ranking_version(day, {"shuffle-20261215"}) == "shuffle-20261216"
    assert ranking_version(day, {"shuffle-20261216"}) == "shuffle-20261216-2"
    # A full run leaves only its own version stored: count up from it, never back to the base.
    assert ranking_version(day, {"shuffle-20261216-2"}) == "shuffle-20261216-3"
    assert ranking_version(day, {"shuffle-20261216-10"}) == "shuffle-20261216-11"
    assert ranking_version(day, {"shuffle-20261215-4"}) == "shuffle-20261216"
    assert ranking_version(day, {"shuffle-20261216", "shuffle-20261216-2"}) == "shuffle-20261216-3"


def test_coview_rank_skips_related_charts_without_an_id():
    charts = pd.DataFrame(
        {"slug": ["a", "b", "c", "d"], "chart_id": [1, 2, 3, 4], "views_365d": [10, 10, 10, 10]}
    ).set_index("slug", drop=False)
    coviews = pd.DataFrame(
        {
            "slug1": ["a", "a", "a"],
            "slug2": ["b", "gone", "c"],
            "coviews": [9, 8, 7],
            "pageviews_1": [10, 10, 10],
            "pageviews_2": [10, 10, 10],
        }
    ).set_index(["slug1", "slug2"])
    out = compute_recommendations(charts, coviews, None, top=6, regularization=0.001, score_method="coviews")
    assert list(out["related_chart"]) == ["b", "c"]
    assert list(out["coview_rank"]) == [1, 2]


def test_cli_writes_the_shuffled_order(monkeypatch):
    from click.testing import CliRunner
    from sqlalchemy import create_engine, text

    import apps.related_charts.cli as mod

    slugs = [f"s{i}" for i in range(8)]
    charts = pd.DataFrame({"slug": slugs, "chart_id": range(1, 9), "views_365d": [100] * 8}).set_index(
        "slug", drop=False
    )
    pairs = [(a, b, 50 - 3 * j) for a in slugs for j, b in enumerate(s for s in slugs if s != a)]
    coviews = pd.DataFrame(pairs, columns=["slug1", "slug2", "coviews"]).set_index(["slug1", "slug2"])
    coviews["pageviews_1"] = 100
    coviews["pageviews_2"] = 100

    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.execute(
            text(
                "CREATE TABLE related_charts (chartId INT, relatedChartId INT, label TEXT, reviewer TEXT,"
                " score REAL, rankingScore REAL, rankingVersion TEXT)"
            )
        )
        conn.execute(text("INSERT INTO related_charts VALUES (1, 2, 'good', 'production', 0.1, 5, 'shuffle-old')"))
    monkeypatch.setattr(mod, "get_engine", lambda: engine)
    monkeypatch.setattr(mod, "load_data", lambda chart_slug: (charts, coviews.copy()))
    monkeypatch.setattr(mod, "stored_versions", lambda engine: {"shuffle-old"})

    result = CliRunner().invoke(mod.cli, ["--score", "coviews"])
    assert result.exit_code == 0, result.output

    rows = pd.read_sql("SELECT * FROM related_charts", engine)
    assert len(rows) == 8 * 6  # the old row is gone
    assert rows["rankingVersion"].str.fullmatch(r"shuffle-\d{8}").all()
    for _, page in rows.groupby("chartId"):
        shown = page.sort_values("rankingScore", ascending=False).head(SHOWN_CARDS)
        # The shown cards are the five with the highest co-view score.
        assert set(shown["relatedChartId"]) == set(page.nlargest(SHOWN_CARDS, "score")["relatedChartId"])
