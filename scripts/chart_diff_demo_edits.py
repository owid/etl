"""Make the same chart edits on the staging servers used to compare versions of the chart-diff page.

    .venv/bin/python scripts/chart_diff_demo_edits.py chart-diff-reference
    .venv/bin/python scripts/chart_diff_demo_edits.py chart-diff-test-7733

The edits cover the kinds of change a reviewer meets: settings (text, map colors, axes, countries), the same edit on
several charts, new data (charts moved between two versions of the same indicator), a new chart, a draft, tags, an
error and conflicts with edits made in production. Running it again skips what is already done, and puts back a
conflict that was resolved. To do that for one chart, add `--only <slug>`.

It only accepts the servers in `ALLOWED`. Chart-sync copies approved edits to production when a PR is merged, and
their PRs are never merged, so the edits can be approved and rejected freely.
"""

import json
from collections.abc import Callable, Iterable
from copy import deepcopy
from typing import Any

import rich_click as click
from sqlalchemy import text
from sqlalchemy.orm import Session

from apps.chart_sync.admin_api import AdminAPI
from apps.wizard.app_pages.chart_diff.chart_diff import configs_are_equal
from apps.wizard.utils import get_staging_creation_time
from etl.config import OWIDEnv
from etl.grapher import model as gm

# Before, after all six parts, and one server for each of the first five parts (named after its PR).
ALLOWED = ("chart-diff-reference", "chart-diff-preview", *(f"chart-diff-test-{pr}" for pr in range(7733, 7738)))
Config = dict[str, Any]


def life_expectancy(c: Config) -> None:
    c["subtitle"] = "The [period life expectancy](#dod:period-life-expectancy) at birth, in a given year."
    c["note"] = "Before 1950, the data covers only some countries."


def electricity_map(c: Config) -> None:
    scale = c["map"]["colorScale"]
    scale.update(baseColorScheme="YlGnBu", colorSchemeInvert=False)
    scale["customNumericValues"] = [0, 20, 40, 60, 80, 90, 95, 99, 100]
    scale.pop("customNumericLabels", None)


def timeline_from_2000(c: Config) -> None:
    c["timelineMinTime"] = 2000


def working_hours(c: Config) -> None:
    c["title"] = "Average annual working hours per worker"
    c["subtitle"] = c["subtitle"].replace(
        "Before 1950, the data comes only from full-time production workers (non-agricultural activities). Starting in",
        "Before 1950, the data covers only full-time production workers outside agriculture. From",
    )
    c["selectedEntityNames"] = [
        "China",
        "United States",
        "United Kingdom",
        "France",
        "Germany",
        "South Korea",
        "Mexico",
    ]
    c["minTime"] = 1950


def health_spending(c: Config) -> None:
    c["xAxis"] = {**c.get("xAxis", {}), "scaleType": "log"}
    c["yAxis"] = {**c.get("yAxis", {}), "min": 50}
    c["note"] = c["note"].split(" The horizontal axis")[0] + " The horizontal axis is logarithmic."


def cobalt(c: Config) -> None:
    c["selectedEntityNames"] = [*dict.fromkeys([*c["selectedEntityNames"], "Czechoslovakia"])]


# Settings, by chart slug.
SETTINGS: dict[str, Callable[[Config], None]] = {
    "life-expectancy": life_expectancy,
    "share-of-the-population-with-access-to-electricity": electricity_map,
    # The same edit on three charts.
    "share-of-children-vaccinated-against-measles": timeline_from_2000,
    "share-of-children-immunized-dtp3": timeline_from_2000,
    "polio-vaccine-coverage-of-one-year-olds": timeline_from_2000,
    "annual-working-hours-per-worker": working_hours,
    "life-expectancy-vs-health-expenditure": health_spending,
    # An error: the data has no such country.
    "cobalt-production": cobalt,
}

# Data: charts moved from one version of their indicators to another that is also in the database.
VERSIONS: dict[str, tuple[str, str]] = {
    # Every value revised, three more years, ten more countries.
    "maternal-deaths-ihme": ("2024-07-08", "2025-08-29"),
    # Most countries and years removed.
    "hazardous-waste-generated-per-capita": ("2025-10-29", "2026-07-31"),
    # A few values of one country revised.
    "crude-birth-rate": ("2024-07-12", "2024-07-11"),
    # Tiny numbers, whose relative changes are huge.
    "share-of-population-living-in-extreme-poverty-2017-prices": ("2025-04-14", "2025-10-09"),
    # Two indicators, both revised, one more year.
    "share-of-children-vaccinated-against-measles-vs-share-vaccinated-against-dpt3": ("2025-07-15", "2026-10-05"),
    # Revisions too small to see.
    "gender-ratio-in-life-expectancy-at-birth": ("2025-10-22", "2024-12-03"),
    "life-expectancy-hmd-unwpp": ("2025-10-22", "2024-12-03"),
    # A new version with exactly the same values.
    "avocado-production": ("2026-11-23", "2026-02-25"),
    "almond-yields": ("2026-11-23", "2026-02-25"),
}

# New charts, copied from an existing one: slug -> (original, changes, published).
NEW: dict[str, tuple[str, Config, bool]] = {
    "demo-internet-use-in-east-africa": (
        "share-of-individuals-using-the-internet",
        {
            "title": "Internet use in East Africa",
            "tab": "line",
            "selectedEntityNames": ["Kenya", "Uganda", "Tanzania", "Ethiopia", "Rwanda"],
        },
        True,
    ),
    "demo-median-age-in-europe": (
        "median-age",
        {"title": "Median age in Europe", "selectedEntityNames": ["Italy", "Germany", "France", "Ireland"]},
        False,
    ),
}

# Conflicts: production edited these charts on 2026-12-30. The branch edits them as they were before that.
CONFLICT: dict[str, Config] = {
    # Both sides changed the title, so someone has to choose.
    "men-weight-categories": {
        "title": "Share of men who are underweight, healthy, overweight or obese",
        "selectedEntityNames": ["United States"],
    },
    # They changed different settings, so there is nothing to choose.
    "share-of-women-defined-as-underweight-healthy-overweight-or-obese": {"selectedEntityNames": ["Japan"]},
}

TAGS_FROM = {"median-age": "life-expectancy"}  # The first chart also gets the second one's tags.

REVIEWED = {
    "annual-working-hours-per-worker": "approved",
    "avocado-production": "approved",
    "life-expectancy-vs-health-expenditure": "rejected",
}


def move_to_version(env: OWIDEnv, config: Config, old: str, new: str) -> None:
    """Point the chart's indicators of version `old` to the same indicators in version `new`."""
    ids = [d["variableId"] for d in config["dimensions"]]
    df = env.read_sql("select id, catalogPath from variables where id in %(ids)s", params={"ids": tuple(ids)})
    paths = {i: p.replace(f"/{old}/", f"/{new}/") for i, p in zip(df["id"], df["catalogPath"]) if f"/{old}/" in p}
    if not paths:
        return
    df = env.read_sql(
        "select id, catalogPath from variables where catalogPath in %(p)s", params={"p": tuple(paths.values())}
    )
    new_ids = dict(zip(df["catalogPath"], df["id"]))
    for d in config["dimensions"]:
        if path := paths.get(d["variableId"]):
            before, d["variableId"] = d["variableId"], int(new_ids[path])
            if config.get("map", {}).get("columnSlug") == str(before):
                config["map"]["columnSlug"] = str(d["variableId"])


def undo_production_edit(session: Session, chart: gm.Chart) -> Config:
    """The settings of a chart from before it was edited in production, as if the server had been created before that.

    The server's database was copied after that edit, so it has the edit too. With another time, it no longer looks like
    the same one, and chart diff finds that both sides changed the chart.
    """
    params = {"chart_id": chart.id, "created": get_staging_creation_time(session)}
    before = session.execute(
        text("""
        select config from chart_revisions
        where chartId = :chart_id and createdAt < :created
        order by id desc limit 1
        """),
        params,
    ).scalar_one()
    session.execute(
        text("""
        update chart_revisions set createdAt = createdAt + interval 1 second
        where chartId = :chart_id and createdAt >= :created
        """),
        params,
    )
    return json.loads(before) if isinstance(before, str) else before


@click.command(help=__doc__)
@click.argument("staging", type=click.Choice(ALLOWED))
@click.option("--only", metavar="SLUG", multiple=True, help="Edit just this chart. Can be given several times.")
def cli(staging: str, only: tuple[str, ...]) -> None:
    env = OWIDEnv.from_staging(staging)
    api = AdminAPI(env)

    def wanted(slugs: Iterable[str]) -> list[str]:
        return [slug for slug in slugs if not only or slug in only]

    if unknown := set(only) - {*SETTINGS, *VERSIONS, *CONFLICT, *NEW, *TAGS_FROM}:
        raise click.BadParameter(f"No demo edit for {', '.join(sorted(unknown))}", param_hint="--only")

    with Session(env.engine) as session:
        for slug in wanted([*SETTINGS, *VERSIONS, *CONFLICT]):
            chart = gm.Chart.load_chart(session, slug=slug)
            config = deepcopy(chart.config)
            if slug in SETTINGS:
                SETTINGS[slug](config)
            elif slug in VERSIONS:
                move_to_version(env, config, *VERSIONS[slug])
            else:
                session.execute(text("delete from chart_diff_conflicts where chartId = :id"), {"id": chart.id})
                session.commit()
                before = undo_production_edit(session, chart)
                config = {**config, "note": "", **before, "version": config["version"], **CONFLICT[slug]}

            if configs_are_equal(config, chart.config):
                session.rollback()
                click.echo(f"= {slug}")
                continue
            session.commit()
            edited_in_production = chart.lastEditedAt
            api.update_chart(chart.id, config)
            if status := REVIEWED.get(slug):
                session.commit()  # Ends the transaction, so that the chart is read again.
                session.add(
                    gm.ChartDiffApprovals(
                        chartId=chart.id,
                        sourceUpdatedAt=chart.updatedAt,
                        targetUpdatedAt=edited_in_production,
                        status=status,  # ty: ignore
                    )
                )
                session.commit()
            click.echo(f"✓ {slug}")

        slugs = env.read_sql("select slug from chart_configs where slug in %(s)s", params={"s": tuple(NEW)})
        for slug in wanted(NEW):
            original, changes, published = NEW[slug]
            if slug in set(slugs["slug"]):
                click.echo(f"= {slug}")
                continue
            config = gm.Chart.load_chart(session, slug=original).config
            config = {k: v for k, v in config.items() if k not in ("id", "version", "isPublished")}
            chart_id = api.create_chart({**config, **changes, "slug": slug})["chartId"]
            if published:
                api.patch_chart(chart_id, published=True)
            click.echo(f"✓ {slug} (new)")

        for slug in wanted(TAGS_FROM):
            chart = gm.Chart.load_chart(session, slug=slug)
            tags = chart.tags(session)
            known = {tag["id"] for tag in tags}
            other = gm.Chart.load_chart(session, slug=TAGS_FROM[slug])
            missing = [t for t in other.tags(session) if t["id"] not in known]
            if missing:
                api.set_tags(chart.id, [*tags, *missing])
            click.echo(f"{'✓' if missing else '='} {slug} (tags)")

    click.echo(f"http://{env.conf.DB_HOST}/etl/wizard/chart-diff")


if __name__ == "__main__":
    cli()
