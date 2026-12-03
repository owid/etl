"""Check charts adopted into ETL against production, and clear what the adoption left in their admin layer.

Run from the repo root, after pushing the chart steps to the branch's staging server:

    .venv/bin/python .claude/skills/migrate-explorer-to-etl/scripts/check_adopted_charts.py \
        --branch my-branch --chart-id 389 --chart-id 712                    # compare with production
    ... --clear                                                              # dry run of the clearing
    ... --clear --apply                                                      # clear on staging

A push removes from the admin layer every value the YAML also holds, so what stays there is what
`adopt_charts.py` pruned from the YAML. `--clear` unsets those fields, and only those: anything else
left in the admin layer is reported and left alone. It writes to the staging server only.
"""

import json
import subprocess

import click

from etl.config import ENV_FILE_PROD, OWIDEnv
from etl.paths import BASE_DIR

UPDATE = str(BASE_DIR / ".claude" / "skills" / "edit-faust-metadata" / "scripts" / "update_chart_config.py")
PYTHON = str(BASE_DIR / ".venv" / "bin" / "python")

# Keys of an admin config that are not chart settings.
BOOKKEEPING = {"$schema", "id", "isPublished", "slug", "version"}
# What `adopt_charts.py` prunes. `dimensions` is held as a whole: a pruned `display` value keeps it there.
CLEARABLE = (
    "dimensions",
    "map.columnSlug",
    "map.colorScale.customNumericLabels",
    "map.colorScale.customNumericColors",
)
# Pruned only when empty: an empty string that hides nothing.
CLEARABLE_IF_EMPTY = ("note", "subtitle", "variantName", "internalNotes", "map.colorScale.legendDescription")
# Lists matched to map bins by position: empty entries at the end change nothing.
TRIMMED = ("map.colorScale.customNumericLabels", "map.colorScale.customNumericColors")


def prunable_if_empty(key: str) -> bool:
    return key in CLEARABLE_IF_EMPTY or key.startswith("map.colorScale.customCategoryLabels.")


def normalize(config: dict) -> dict:
    """A flat config without the empty values `adopt_charts.py` prunes, to compare staging with production."""
    out = {}
    for key, value in config.items():
        if key in TRIMMED:
            value = list(value)
            while value and not value[-1]:
                value.pop()
            if not value:
                continue
        elif value == "" and prunable_if_empty(key):
            continue
        out[key] = value
    return out


def flat(config: dict, prefix: str = "") -> dict:
    """Leaves of a config by dotted path. Lists (and so `dimensions`) count as one value."""
    out = {}
    for key, value in config.items():
        if isinstance(value, dict):
            out.update(flat(value, f"{prefix}{key}."))
        else:
            out[f"{prefix}{key}"] = value
    return out


def read(env: OWIDEnv, chart_ids: tuple[int, ...]) -> dict[int, dict]:
    ids = ",".join(str(i) for i in chart_ids)
    df = env.read_sql(
        f"""SELECT c.id, c.etlConfigCatalogPath AS etl, f.config AS full_config, a.config AS admin
            FROM charts c JOIN chart_configs f ON f.id = c.configId
            JOIN chart_configs a ON a.id = c.patchConfigId WHERE c.id IN ({ids})"""
    )
    return {
        int(r.id): {"etl": r.etl, "full": flat(json.loads(r.full_config)), "admin": flat(json.loads(r.admin))}
        for r in df.itertuples()
    }


@click.command()
@click.option("--branch", required=True, help="Branch whose staging server to read (and clear).")
@click.option("--chart-id", "chart_ids", type=int, multiple=True, required=True, help="charts.id. Repeatable.")
@click.option("--clear", is_flag=True, help="Clear the pruned fields left in the admin layer (dry run).")
@click.option("--apply", is_flag=True, help="With --clear: write to the staging server.")
def main(branch: str, chart_ids: tuple[int, ...], clear: bool, apply: bool) -> None:
    staging = read(OWIDEnv.from_staging(branch), chart_ids)

    if clear:
        for chart_id in chart_ids:
            chart = staging[chart_id]
            if not chart["etl"]:
                raise click.ClickException(f"Chart {chart_id} is not in ETL on staging yet: push its step first.")
            left = [k for k in chart["admin"] if k not in BOOKKEEPING]
            fields = [k for k in left if k in CLEARABLE or (chart["admin"][k] == "" and prunable_if_empty(k))]
            other = [k for k in left if k not in fields]
            if other:
                click.secho(f"{chart_id}: left alone, not a pruned field: {other}", fg="red")
            if not fields:
                continue
            cmd = [PYTHON, UPDATE, "--branch", branch, "--chart-id", str(chart_id)]
            for field in fields:
                cmd += ["--unset", field]
            if not apply:
                cmd.append("--dry-run")
            result = subprocess.run(cmd, capture_output=True, text=True)
            if result.returncode != 0:
                raise click.ClickException(f"Chart {chart_id}: {result.stdout[-500:]}{result.stderr[-500:]}")
            click.echo(f"{chart_id}: {'cleared' if apply else 'would clear'} {fields}")
        return

    assert ENV_FILE_PROD, "ENV_FILE_PROD is not set: production is what the charts are compared with."
    prod = read(OWIDEnv.from_env_file(ENV_FILE_PROD), chart_ids)
    for chart_id in chart_ids:
        s, p = staging[chart_id], prod[chart_id]
        sf, pf = normalize(s["full"]), normalize(p["full"])
        diff = sorted(k for k in set(sf) | set(pf) if sf.get(k) != pf.get(k) and k != "version")
        admin = sorted(k for k in s["admin"] if k not in BOOKKEEPING)
        unexpected = [k for k in diff if k not in CLEARABLE]
        status = "ok" if s["etl"] and not admin and not unexpected else "CHECK"
        click.secho(
            f"{chart_id}: {status} | in ETL: {bool(s['etl'])} | left in admin: {admin or '-'} | "
            f"differs from production: {diff or '-'}",
            fg=None if status == "ok" else "red",
        )


if __name__ == "__main__":
    main()
