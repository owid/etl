"""Generate "related charts" recommendations from chart coviews.

Coviews (two charts viewed in the same browsing session, from BigQuery
`prod_exports.coviews_by_day_page`) turned out to be a simple and
effective signal for related content. This CLI computes the top related charts
for every chart (or a single one) and writes them to the `related_charts`
MySQL table with `reviewer='production'`, where they are consumed by the
site baker for the "Related charts" section on data pages.

With `--order shuffle` (the default), each chart's top `SHOWN_CARDS` related charts are shown in
a random order, drawn again every day. The cards stay the co-view top picks; only their order changes.
Sorted by co-views, a card's slot is its co-view rank on every page, so clicks can't tell position from
relevance; shuffling breaks that link, so the order can later be learned from clicks. The order goes in
`rankingScore` (the site sorts by it before `score`) and is tagged with `rankingVersion`
(`shuffle-YYYYMMDD`), which data pages send with every click on a card. `--order coviews` writes the
plain co-view order with both columns NULL, which is how the site ordered cards before.

Use the wizard app `related_charts` to eyeball the quality of recommendations.
"""

import datetime as dt
import re
import zlib

import click
import numpy as np
import pandas as pd
import structlog
from rich_click.rich_command import RichCommand
from sqlalchemy import text
from tqdm.auto import tqdm

from etl import config
from etl.db import get_engine

config.enable_sentry()
log = structlog.get_logger()

# Related-chart cards a data page shows (owid-grapher: site/RelatedDataCharts). Only these are shuffled.
SHOWN_CARDS = 5
ORDERS = ("shuffle", "coviews")


def load_data(chart_slug: str | None) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Load chart data and coview sessions DataFrame.

    Returns:
        charts: DataFrame indexed by slug, containing metadata (like chart_id, views_365d, etc.)
        coviews_df: DataFrame with MultiIndex (slug1, slug2)
                    and columns ['coviews', 'pageviews'].
    """
    # Imported here: it pulls in sentence-transformers (torch, transformers), which only loading needs.
    from apps.wizard.app_pages.related_charts import data

    log.info("Loading chart data...")
    charts = data.get_raw_charts().set_index("slug", drop=False)

    # If chart_slug is provided, verify it's in charts
    if chart_slug and chart_slug not in charts.index:
        log.warning("Chart slug not found in data. Exiting.", chart_slug=chart_slug)
        return pd.DataFrame(), pd.DataFrame()

    log.info("Loading coview sessions...")
    coviews_df = data.get_coviews_sessions(
        after_date=str(dt.date.today() - dt.timedelta(days=365)), min_sessions=3
    ).to_frame(name="coviews")

    # If a single chart slug is given, filter for that slug1 only
    if chart_slug:
        coviews_df = coviews_df[coviews_df.index.get_level_values("slug1") == chart_slug]

    # Filter out any coviews rows whose slug1 isn't in our charts
    coviews_df = coviews_df[coviews_df.index.get_level_values("slug1").isin(charts.index)]

    # Add pageviews of slug2 to coviews dataframe
    coviews_df["pageviews_1"] = charts["views_365d"].reindex(coviews_df.index.get_level_values("slug1")).values
    coviews_df["pageviews_2"] = charts["views_365d"].reindex(coviews_df.index.get_level_values("slug2")).values

    return charts, coviews_df


def compute_recommendations(
    charts: pd.DataFrame,
    coviews_df: pd.DataFrame,
    chart_slug: str | None,
    top: int,
    regularization: float,
    score_method: str,
) -> pd.DataFrame:
    """
    Given charts and coview data, compute a DataFrame of recommended pairs:
    chosen_chart, related_chart, chartId, relatedChartId, etc.

    The 'score' is computed as:
        score = coviews - regularization * pageviews

    Args:
        charts: DataFrame of chart metadata.
        coviews_df: DataFrame with columns ['coviews', 'pageviews'].
        chart_slug: Optional single slug to process; otherwise compute for all slugs.
        top: How many top-related charts to retrieve for each slug.
        regularization: Factor to penalize high-view charts.
        score_method: Scoring method to use for recommendations.

    Returns:
        A DataFrame of recommended chart pairs (chosen_chart, related_chart, score, etc.).
    """
    # If we failed to load data (e.g., an invalid slug), return empty
    if charts.empty or coviews_df.empty:
        return pd.DataFrame()

    # Compute the score
    if score_method == "coviews":
        coviews_df["score"] = coviews_df["coviews"] - regularization * coviews_df["pageviews_2"]
    elif score_method == "jaccard":
        coviews_df["score"] = coviews_df["coviews"] / (
            coviews_df["pageviews_1"] + coviews_df["pageviews_2"] - coviews_df["coviews"]
        )
    # If a single chart slug is requested, ensure we only keep those rows
    if chart_slug:
        if chart_slug not in coviews_df.index.get_level_values("slug1"):
            log.info("No coview data for this chart slug.", chart_slug=chart_slug)
            return pd.DataFrame()
        coviews_df = coviews_df.loc[[chart_slug]]

    recommended_rows = []

    # Group by 'slug1' so each group has all charts related to that slug1
    grouped = coviews_df.groupby(level="slug1", sort=False)
    log.info("Calculating related charts...")

    for slug1, group in tqdm(grouped, desc="Calculating related charts"):
        top_related = group.sort_values("score", ascending=False).head(top)
        for related_slug, score in zip(top_related.index.get_level_values("slug2"), top_related["score"]):
            recommended_rows.append({"chosen_chart": slug1, "related_chart": related_slug, "score": score})

    if not recommended_rows:
        return pd.DataFrame()

    # Build the recommendations DataFrame
    recommended_df = pd.DataFrame(recommended_rows)
    recommended_df["chartId"] = recommended_df["chosen_chart"].map(charts["chart_id"])
    recommended_df["relatedChartId"] = recommended_df["related_chart"].map(charts["chart_id"])
    recommended_df["label"] = "good"
    recommended_df["reviewer"] = "production"

    # Warn if some related_chart slugs can't be mapped to chartIds
    ix_missing = recommended_df["relatedChartId"].isnull()
    if ix_missing.any():
        log.warning("Chart ID not found for some related chart slugs.", n_missing=ix_missing.sum())
        recommended_df = recommended_df[~ix_missing]

    # Rank by score within each chart (rows are already sorted), after dropping unmapped charts.
    recommended_df = recommended_df.reset_index(drop=True)
    recommended_df["coview_rank"] = recommended_df.groupby("chosen_chart").cumcount() + 1

    return recommended_df


def shuffle_order(recommended_df: pd.DataFrame, rng: np.random.Generator, shown_cards: int = SHOWN_CARDS) -> pd.Series:
    """Ranking score that shows each chart's co-view top `shown_cards` in a random order.

    The shuffled cards get `shown_cards`..1 and the rest −coview_rank, so scores are distinct within a chart
    and the site's order (`rankingScore DESC`) is exactly the stored one.
    """
    top = recommended_df["coview_rank"] <= shown_cards
    # A random key per card, ranked within its chart: an independent permutation for every chart.
    key = pd.Series(rng.random(len(recommended_df)), index=recommended_df.index)
    position = key[top].groupby(recommended_df.loc[top, "chartId"]).rank(method="first")
    ranking_score = (-recommended_df["coview_rank"]).astype(float)
    ranking_score[top] = shown_cards + 1 - position
    return ranking_score


def ranking_version(day: dt.date, stored: set[str]) -> str:
    """`shuffle-YYYYMMDD`, or the next `-2`, `-3`, … after the highest one stored for that day.

    A version is never reused for another order: pages baked with it keep sending it with their clicks.
    A full run deletes the earlier rows, so only the latest version of the day is still stored; counting
    up from it (not filling gaps) keeps a third run from going back to `shuffle-YYYYMMDD`.
    """
    base = f"shuffle-{day:%Y%m%d}"
    runs = [1 for v in stored if v == base] + [
        int(v.rsplit("-", 1)[1]) for v in stored if re.fullmatch(rf"{base}-\d+", v)
    ]
    if not runs:
        return base
    return f"{base}-{max(runs) + 1}"


def apply_order(recommended_df: pd.DataFrame, order: str, version: str | None) -> pd.DataFrame:
    """Fill `rankingScore` and `rankingVersion`; NULL in the `coviews` order (the site then sorts by `score`)."""
    out = recommended_df.copy()
    if order == "coviews":
        out["rankingScore"] = None
        out["rankingVersion"] = None
        return out
    assert version is not None
    # Seeded by the version, so a run can be reproduced from the same inputs.
    rng = np.random.default_rng(zlib.crc32(version.encode()))
    out["rankingScore"] = shuffle_order(out, rng)
    out["rankingVersion"] = version
    return out


def stored_versions(engine) -> set[str]:
    """Ranking versions in `related_charts`. Fails when the owid-grapher migration adding them hasn't run."""
    with engine.connect() as conn:
        columns = {r[0] for r in conn.execute(text("SHOW COLUMNS FROM related_charts"))}
        missing = {"rankingScore", "rankingVersion"} - columns
        if missing:
            raise RuntimeError(
                f"related_charts lacks {sorted(missing)}: deploy the owid-grapher migration first, "
                "or run with --order coviews."
            )
        rows = conn.execute(text("SELECT DISTINCT rankingVersion FROM related_charts WHERE rankingVersion IS NOT NULL"))
        return {r[0] for r in rows}


def write_recommendations(engine, recommended_df: pd.DataFrame, charts: pd.DataFrame, chart_slug: str | None) -> None:
    """
    Writes the recommended DataFrame to the 'related_charts' table in the database.
    If 'chart_slug' is specified, only deletes existing rows for that slug before inserting.
    Otherwise, clears all 'production' rows first.
    """
    if recommended_df.empty:
        log.info("No related charts found. Nothing to write.")
        return

    columns = ["chartId", "relatedChartId", "label", "reviewer", "score"]
    # Only written when set, so `--order coviews` still works before the owid-grapher migration.
    if recommended_df["rankingVersion"].notnull().any():
        columns += ["rankingScore", "rankingVersion"]

    with engine.begin() as conn:
        if chart_slug:
            log.info("Deleting existing 'production' reviews for this chart.", chart_slug=chart_slug)
            conn.execute(
                text("""
                    DELETE FROM related_charts
                    WHERE reviewer = 'production' AND chartId = :chartId
                """),
                {"chartId": charts.loc[chart_slug, "chart_id"]},
            )
        else:
            log.info("Deleting all existing 'production' reviews.")
            conn.execute(text("DELETE FROM related_charts WHERE reviewer = 'production'"))

        log.info("Inserting new related chart records.", rows=len(recommended_df))
        recommended_df[columns].to_sql("related_charts", con=conn, if_exists="append", index=False)


@click.command(name="related-charts", cls=RichCommand, help=__doc__)
@click.option(
    "--chart-slug",
    type=str,
    help="Get related charts only for the chart with this slug.",
)
@click.option(
    "--top",
    type=int,
    default=6,
    help="Pick the top N related charts.",
)
@click.option(
    "--regularization", type=float, default=0.001, help="Factor by which to penalize charts with high pageviews."
)
@click.option(
    "--score",
    type=click.Choice(["jaccard", "coviews"]),
    default="jaccard",
    help="Scoring method to use for recommendations.",
)
@click.option(
    "--order",
    type=click.Choice(ORDERS),
    default="shuffle",
    show_default=True,
    help="shuffle: the top 5 cards in a random order, drawn again every day. coviews: the plain co-view order.",
)
@click.option(
    "--dry-run/--no-dry-run",
    default=False,
    help="If set, no changes will be written to the database.",
)
def cli(chart_slug: str | None, top: int, regularization: float, score: str, order: str, dry_run: bool) -> None:
    """
    Generates a table of related charts (by coviews) and optionally writes them
    to the database. If a single chart slug is provided, only that chart's
    related charts will be generated.
    """
    engine = get_engine()

    # 1. Load data (no score calculated here)
    charts, coviews_df = load_data(chart_slug)

    # 2. Compute recommendations (score is applied here)
    recommended_df = compute_recommendations(charts, coviews_df, chart_slug, top, regularization, score)

    if recommended_df.empty:
        log.info("No recommendations generated. Exiting.")
        return

    # 3. Order the cards (the shuffle needs the versions already stored, to never reuse one)
    version = None
    if order == "shuffle":
        version = ranking_version(dt.date.today(), set() if dry_run else stored_versions(engine))
    recommended_df = apply_order(recommended_df, order, version)
    log.info("Card order chosen.", order=order, ranking_version=version)

    # 4. Dry-run check
    if dry_run:
        log.info("Dry run mode enabled. No changes will be written to the database.")
        log.info("Recommended DataFrame preview:", data=recommended_df.head())
        return

    # 5. Otherwise, write to DB
    write_recommendations(engine, recommended_df, charts, chart_slug)
    log.info("Related charts updated successfully.")


if __name__ == "__main__":
    cli()
