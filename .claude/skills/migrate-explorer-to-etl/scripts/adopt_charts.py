"""Adopt admin charts into ETL as YAML-only `viz://chart` steps, in bulk.

For each chart id, this:

1. writes a single-chart skeleton at `etl/steps/viz/chart/<ns>/latest/<slug>.config.yml`, where `<ns>` is
   the namespace of the chart's first y indicator;
2. points it at the existing chart (`etl chart-config-id lookup`);
3. registers the step in the DAG file, depending on every grapher dataset the chart reads;
4. copies the chart's live admin config into the YAML (`etl chart-pull --apply`);
5. prunes fields that carry no information (see `prune`);
6. reports any admin field the pull left out, to be copied by hand.

It reads production (`ENV_FILE_PROD`) and writes only local files. Pruned fields stay in the chart's admin
layer, so the chart reports as drifted until they are cleared on the branch's staging server: the command
to do so is printed per chart (run it with `--dry-run` first). Charts that already have an ETL step
are skipped. Run from the repo root:

    .venv/bin/python .claude/skills/migrate-explorer-to-etl/scripts/adopt_charts.py \
        --dag dag/global_health.yml --chart-id 389 --chart-id 712
"""

import json
import re
import subprocess
import sys
from pathlib import Path

import click

from etl.config import ENV_FILE_PROD, OWIDEnv
from etl.dag_helpers import load_dag
from etl.files import ruamel_dump, ruamel_load
from etl.paths import BASE_DIR, STEP_DIR

ETL = str(BASE_DIR / ".venv" / "bin" / "etl")
# Keys of an admin config that are not chart settings, or that the YAML holds elsewhere.
NOT_CHART_FIELDS = {"$schema", "id", "version", "isPublished", "slug", "dimensions"}
CLEAR = ".venv/bin/python .claude/skills/edit-faust-metadata/scripts/update_chart_config.py"


def chart_info(env: OWIDEnv, chart_ids: list[int]) -> dict[int, dict]:
    """Slug, schema version, topic tags, grapher datasets and existing ETL step of each chart."""
    ids = ",".join(str(i) for i in chart_ids)
    charts = env.read_sql(
        f"""SELECT c.id, c.etlConfigCatalogPath, c.isInheritanceEnabled, cc.config, pc.config AS patch
            FROM charts c JOIN chart_configs cc ON cc.id = c.configId
            JOIN chart_configs pc ON pc.id = c.patchConfigId WHERE c.id IN ({ids})"""
    )
    tags = env.read_sql(
        f"""SELECT ct.chartId, t.name FROM chart_tags ct JOIN tags t ON t.id = ct.tagId
            WHERE ct.chartId IN ({ids}) ORDER BY ct.keyChartLevel DESC, t.name"""
    )
    info = {}
    for row in charts.itertuples():
        config = json.loads(row.config)
        dims = config.get("dimensions", [])
        variable_ids = ",".join(str(d["variableId"]) for d in dims)
        paths = env.read_sql(f"SELECT id, catalogPath, display FROM variables WHERE id IN ({variable_ids})")
        path_by_id = dict(zip(paths["id"], paths["catalogPath"]))
        # Display of each indicator, keyed by the short `table#short_name` form the YAML uses.
        displays = {
            path.rsplit("/", 1)[-1]: json.loads(display or "{}")
            for path, display in zip(paths["catalogPath"], paths["display"])
        }
        missing = [d["variableId"] for d in dims if not path_by_id.get(d["variableId"])]
        # What the chart's indicators set: with inheritance on, an empty value on the chart hides theirs.
        indicator_configs = env.read_sql(
            f"""SELECT cc.config FROM variables v JOIN chart_configs cc ON cc.id = v.patchConfigIdETL
                WHERE v.id IN ({variable_ids})"""
        )
        inherited: dict = {}
        if row.isInheritanceEnabled:
            for c in indicator_configs["config"]:
                inherited.update(json.loads(c))
        if missing:
            raise click.ClickException(f"Chart {row.id}: variables without a catalog path: {missing}")
        # grapher/<ns>/<version>/<dataset>/<table>#<short> -> data://grapher/<ns>/<version>/<dataset>
        datasets = []
        for d in sorted(dims, key=lambda d: d["property"] != "y"):
            dataset = path_by_id[d["variableId"]].split("#")[0].rsplit("/", 1)[0]
            if dataset not in datasets:
                datasets.append(dataset)
        info[int(row.id)] = {
            "slug": config["slug"],
            "schema": config["$schema"].rsplit(".", 2)[-2],
            "tags": tags.loc[tags["chartId"] == row.id, "name"].tolist(),
            "datasets": datasets,
            "namespace": datasets[0].split("/")[1],
            # A missing value comes back as None or NaN depending on the other rows: keep only a real path.
            "etl_step": row.etlConfigCatalogPath if isinstance(row.etlConfigCatalogPath, str) else None,
            "displays": displays,
            "inherited": inherited,
            # Fields the chart sets in the admin, to check that the pull brought each of them over.
            "admin_fields": sorted(set(json.loads(row.patch)) - NOT_CHART_FIELDS),
            "admin_map": json.loads(row.patch).get("map"),
        }
    return info


def prune(config_path: Path, displays: dict[str, dict], inherited: dict) -> list[str]:
    """Drop fields from the pulled YAML that carry no information. Returns what was dropped.

    `inherited` is the chart config of the chart's indicators when the chart has inheritance on (else empty):
    an empty value on the chart is kept where it hides a value the chart would inherit.

    - `map.columnSlug` naming the chart's only y indicator: grapher falls back to it anyway.
    - Empty entries at the end of `map.colorScale.customNumericLabels` and `customNumericColors` (the whole
      list when all of it is empty), and `customNumericColors` when `customNumericColorsActive` is not set.
    - Empty strings: `note`, `subtitle`, `variantName`, `internalNotes`, `map.colorScale.legendDescription`
      and the entries of `map.colorScale.customCategoryLabels`.
    - `display` values of an indicator that equal the ones the indicator already has.
    """
    doc = ruamel_load(config_path)
    view = doc["views"][0]
    config = view.get("config") or {}
    dropped = []

    for key in ("note", "subtitle", "variantName", "internalNotes"):
        if config.get(key) == "" and key not in inherited:
            del config[key]
            dropped.append(key)

    y = view.get("indicators", {}).get("y", [])
    y_paths = [i["catalogPath"] if isinstance(i, dict) else i for i in y]
    map_config = config.get("map") or {}
    if len(y_paths) == 1 and map_config.get("columnSlug") == y_paths[0]:
        del map_config["columnSlug"]
        dropped.append("map.columnSlug")

    color_scale = map_config.get("colorScale") or {}
    inherited_scale = (inherited.get("map") or {}).get("colorScale") or {}
    # Grapher ignores the custom colours unless they are switched on.
    if "customNumericColors" in color_scale and not (
        color_scale.get("customNumericColorsActive") or inherited_scale.get("customNumericColorsActive")
    ):
        del color_scale["customNumericColors"]
        dropped.append("map.colorScale.customNumericColors")
    # The admin editor writes one placeholder per map bin: an empty label or colour means "no override".
    # Entries are matched to bins by position, so only the empty ones at the end can go.
    for key in ("customNumericLabels", "customNumericColors"):
        values = color_scale.get(key)
        if values is None or key in inherited_scale:
            continue
        keep = len(values)
        while keep and not values[keep - 1]:
            keep -= 1
        if keep == len(values):
            continue
        if keep:
            del values[keep:]
        else:
            del color_scale[key]
        dropped.append(f"map.colorScale.{key}")
    if color_scale.get("legendDescription") == "" and "legendDescription" not in inherited_scale:
        del color_scale["legendDescription"]
        dropped.append("map.colorScale.legendDescription")
    labels = color_scale.get("customCategoryLabels")
    if labels is not None:
        for key in [k for k, v in labels.items() if v == "" and k not in (inherited_scale.get("customCategoryLabels") or {})]:
            del labels[key]
            dropped.append("map.colorScale.customCategoryLabels")
        if not labels:
            del color_scale["customCategoryLabels"]

    for group in view.get("indicators", {}).values():
        for indicator in group:
            if not isinstance(indicator, dict) or "display" not in indicator:
                continue
            own = displays.get(indicator["catalogPath"].rsplit("/", 1)[-1], {})
            for key in [k for k, v in indicator["display"].items() if own.get(k) == v]:
                del indicator["display"][key]
                dropped.append(f"display.{key}")
            if not indicator["display"]:
                del indicator["display"]

    if dropped:
        config_path.write_text(ruamel_dump(doc))
    return dropped


def copy_unpulled_map(config_path: Path, admin_map: dict | None) -> bool:
    """Copy the chart's `map` from its admin config when the pull left it out. Returns whether it did.

    `chart-pull` skips the whole `map` when its `columnSlug` names a variable without a catalog path (an old
    variable that is not among the chart's indicators). The rest of the map still applies, so copy it without
    that pin: grapher then falls back to the chart's own indicator.
    """
    doc = ruamel_load(config_path)
    config = doc["views"][0].setdefault("config", {})
    if not admin_map or "map" in config:
        return False
    config.insert(0, "map", {k: v for k, v in admin_map.items() if k != "columnSlug"})
    config_path.write_text(ruamel_dump(doc))
    return "columnSlug" in admin_map


def add_dag_entry(dag_path: Path, step: str, datasets: list[str]) -> None:
    text = dag_path.read_text() if dag_path.exists() else "steps:\n"
    if f"  {step}:\n" in text:
        return
    # A private dataset is declared as `data-private://` everywhere in the DAG.
    dag = load_dag()
    uris = [f"data-private://{d}" if f"data-private://{d}" in dag else f"data://{d}" for d in datasets]
    entry = f"  {step}:\n" + "".join(f"    - {uri}\n" for uri in uris)
    dag_path.write_text(text.rstrip("\n") + "\n" + entry)


def run(cmd: list[str]) -> None:
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        sys.stderr.write(result.stdout[-3000:] + result.stderr[-3000:])
        raise click.ClickException(f"Command failed: {' '.join(cmd)}")


@click.command()
@click.option("--chart-id", "chart_ids", type=int, multiple=True, required=True, help="charts.id. Repeatable.")
@click.option("--dag", "dag_file", type=click.Path(path_type=Path), required=True, help="DAG file to register in.")
def main(chart_ids: tuple[int, ...], dag_file: Path) -> None:
    assert ENV_FILE_PROD, "ENV_FILE_PROD is not set: production is the only valid source for adoption."
    env = OWIDEnv.from_env_file(ENV_FILE_PROD)
    info = chart_info(env, list(chart_ids))

    for chart_id in chart_ids:
        chart = info[chart_id]
        if chart["etl_step"]:
            click.echo(f"{chart_id} {chart['slug']}: already in ETL ({chart['etl_step']}), skipped")
            continue
        short_name = chart["slug"].replace("-", "_")
        config_path = STEP_DIR / "viz" / "chart" / chart["namespace"] / "latest" / f"{short_name}.config.yml"
        if config_path.exists():
            click.echo(f"{chart_id} {chart['slug']}: {config_path.relative_to(BASE_DIR)} exists, skipped")
            continue
        if not chart["tags"]:
            raise click.ClickException(f"Chart {chart_id} has no tags: set topic_tags by hand.")

        # Skeleton: the single-chart shape, with nothing but the chart's identity.
        config_path.parent.mkdir(parents=True, exist_ok=True)
        tags = "".join(f'  - "{t}"\n' for t in chart["tags"])
        config_path.write_text(
            f'grapher_schema: "{chart["schema"]}"\n'
            f"slug: {chart['slug']}\n"
            f"topic_tags:\n{tags}"
            "dimensions: []\n"
            "views:\n"
            "  - dimensions: {}\n"
        )
        step = f"viz://chart/{chart['namespace']}/latest/{short_name}"
        add_dag_entry(dag_file, step, chart["datasets"])
        run([ETL, "chart-config-id", "lookup", str(config_path), "--chart-id", str(chart_id), "--env", ENV_FILE_PROD])
        run([ETL, "chart-pull", str(config_path), "--chart-id", str(chart_id), "--apply"])
        # YAML reads `1e-09` as text: a number in exponent form needs a decimal point.
        text = config_path.read_text()
        config_path.write_text(re.sub(r"^(\s*(?:- |\w+: )-?\d+)(e[-+]?\d+)\s*$", r"\1.0\2", text, flags=re.M))
        stale_pin = copy_unpulled_map(config_path, chart["admin_map"])
        dropped = prune(config_path, chart["displays"], chart["inherited"]) + (["map.columnSlug"] if stale_pin else [])
        click.echo(f"{chart_id} {chart['slug']}: {config_path.relative_to(BASE_DIR)}  pruned: {dropped or '-'}")
        # `chart-pull` leaves out a field it can't translate. Copy such a field by hand from the admin config.
        pulled = ruamel_load(config_path)["views"][0].get("config") or {}
        missing = [f for f in chart["admin_fields"] if f not in pulled]
        if missing:
            click.secho(f"    NOT PULLED, copy by hand from the admin config: {missing}", fg="red")
        if dropped:
            # Pruned fields stay in the chart's admin layer until cleared there, on the branch's staging server.
            # A `display` value lives inside `dimensions`, which the admin layer holds as a whole.
            fields = sorted({"dimensions" if f.startswith("display.") else f for f in dropped})
            unset = " ".join(f"--unset {f}" for f in fields)
            click.echo(f"    clear on staging: {CLEAR} --branch <branch> --chart-id {chart_id} {unset}")


if __name__ == "__main__":
    main()
