"""List the static images on OWID pages that were built from a dataset's data, for /update-dataset.

A static image (a PNG/SVG in the admin image library, placed in a gdoc) doesn't pick up new data the way a grapher
chart does. This finds the ones an update leaves stale, so the updater can offer to refresh them:

  1. the dataset's source names, from its origins in the grapher DB: producer, attribution_short and title, plus
     any acronym in parentheses in those ("Luxembourg Income Study (LIS)" -> "LIS") or standing alone ("WHO"),
     matched as a whole word however short. Origins shared with many other datasets are left out and named in the
     report: they are inputs every dataset carries (population, regions), and their names ("Population") match
     unrelated images;
  2. the dataset's topic tags: the tags of every chart that plots one of its variables;
  3. the published posts with any of those tags, leaving out data insights and /latest announcements (dated pieces,
     not refreshed in place);
  4. the current images those posts place, latest version only: by image block (`posts_gdocs_x_images`) or by
     `{.static-viz}` block (`posts_gdocs_links` to a static viz's desktop and mobile images), kept when their OCR
     text (`images.extractedText`), alt text or filename names one of the source names.

For each image it says whether a pipeline already rebuilds it: a registered static viz (`static_viz`) or an
`viz://static` step whose files mention its filename. It reads the grapher DB through `OWID_ENV`, so it honours
`STAGING=<branch>`:

    STAGING=<branch> .venv/bin/python .claude/skills/update-dataset/scripts/find_static_images.py <namespace>/<version>/<short_name>

    ... --json <path>    # also the pages and images as JSON, for the referencing-prose audit to read those pages

The report says how many pages and images it looked at, and lists the images with no readable text apart: nothing in
them could be matched, so they were not checked.

A match is evidence, not proof: open each image before offering to refresh it.
"""

import argparse
import json
import re
import sys
from pathlib import Path

import pandas as pd

from etl import paths
from etl.config import OWID_ENV

# Post types left out: dated pieces that aren't refreshed in place.
EXCLUDED_POST_TYPES = ("data-insight", "announcement")
# Source names shorter than this are ignored (too likely to match unrelated text).
MIN_NAME_LENGTH = 4
# Characters of OCR text shown around a match.
SNIPPET_RADIUS = 60
# An origin on the variables of more datasets than this is a shared input (population, regions), not the dataset's
# own source. A dataset's own origin recurs across a few of its versions and siblings, not across dozens.
SHARED_ORIGIN_DATASETS = 20
# Where viz://static steps live.
STATIC_STEPS_DIR = paths.STEP_DIR / "viz" / "static"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("dataset", help="<namespace>/<version>/<short_name>, as in the grapher dataset's catalogPath")
    parser.add_argument("--term", action="append", default=[], help="Extra source name to match (repeatable).")
    parser.add_argument("--tag", action="append", default=[], help="Extra topic tag name to include (repeatable).")
    parser.add_argument("--json", type=Path, help="Also write the matches, with their pages, to this file.")
    args = parser.parse_args()

    catalog_path = args.dataset.strip("/")
    dataset_ids = OWID_ENV.read_sql("SELECT id FROM datasets WHERE catalogPath = %(p)s", params={"p": catalog_path})[
        "id"
    ].tolist()
    if not dataset_ids:
        sys.exit(f"No grapher dataset with catalogPath {catalog_path} in {OWID_ENV.name}. Upload it first.")

    # Collect the dataset's source names and topic tags.
    origins = OWID_ENV.read_sql(
        """SELECT o.producer, o.attributionShort, o.title,
            (SELECT COUNT(DISTINCT v2.datasetId) FROM origins_variables ov2 JOIN variables v2 ON v2.id = ov2.variableId
             WHERE ov2.originId = o.id) AS datasets
        FROM origins o WHERE o.id IN (
            SELECT ov.originId FROM origins_variables ov JOIN variables v ON v.id = ov.variableId
            WHERE v.datasetId IN %(ids)s)""",
        params={"ids": tuple(dataset_ids)},
    )
    own, shared = own_origins(origins)
    names, acronyms = source_terms(
        own[["producer", "attributionShort", "title"]].to_numpy().ravel().tolist() + args.term
    )
    tags = OWID_ENV.read_sql(
        """SELECT DISTINCT t.id, t.name FROM chart_tags ct JOIN tags t ON t.id = ct.tagId
        JOIN chart_dimensions cd ON cd.chartId = ct.chartId JOIN variables v ON v.id = cd.variableId
        WHERE v.datasetId IN %(ids)s""",
        params={"ids": tuple(dataset_ids)},
    )
    if args.tag:
        extra = OWID_ENV.read_sql("SELECT id, name FROM tags WHERE name IN %(n)s", params={"n": tuple(args.tag)})
        tags = pd.concat([tags, extra]).drop_duplicates("id")
    if tags.empty:
        sys.exit("No topic tags found on the dataset's charts; pass --tag <name>.")

    # Find the current images placed in the tagged posts, by image block or by `{.static-viz}` block.
    images = OWID_ENV.read_sql(
        """SELECT DISTINCT i.id, i.filename, i.originalWidth AS width, i.originalHeight AS height,
            i.extractedText, i.defaultAlt, g.id AS gdocId, g.slug, g.type, 'image' AS block
        FROM posts_gdocs g
        JOIN posts_gdocs_x_tags xt ON xt.gdocId = g.id
        JOIN posts_gdocs_x_images xi ON xi.gdocId = g.id
        JOIN images i ON i.id = xi.imageId
        WHERE g.published = 1 AND g.type NOT IN %(excluded)s AND xt.tagId IN %(tags)s AND i.replacedBy IS NULL
        UNION
        SELECT DISTINCT i.id, i.filename, i.originalWidth AS width, i.originalHeight AS height,
            i.extractedText, i.defaultAlt, g.id AS gdocId, g.slug, g.type, 'static-viz' AS block
        FROM posts_gdocs g
        JOIN posts_gdocs_x_tags xt ON xt.gdocId = g.id
        JOIN posts_gdocs_links pgl ON pgl.sourceId = g.id AND pgl.linkType = 'static-viz'
        JOIN static_viz sv ON sv.name = pgl.target
        JOIN images shown ON shown.id IN (sv.imageId, sv.mobileImageId)
        JOIN images i ON i.filename = shown.filename AND i.replacedBy IS NULL
        WHERE g.published = 1 AND g.type NOT IN %(excluded)s AND xt.tagId IN %(tags)s""",
        params={"excluded": EXCLUDED_POST_TYPES, "tags": tuple(tags["id"].tolist())},
    )
    # Matched by filename: a static viz keeps the id of the image it was made with, even after that image is replaced.
    registered = set(
        OWID_ENV.read_sql(
            "SELECT DISTINCT i.filename FROM static_viz sv JOIN images i ON i.id IN (sv.imageId, sv.mobileImageId)"
        )["filename"]
    )

    pages = OWID_ENV.read_sql(
        """SELECT COUNT(DISTINCT g.id) AS n FROM posts_gdocs g JOIN posts_gdocs_x_tags xt ON xt.gdocId = g.id
        WHERE g.published = 1 AND g.type NOT IN %(excluded)s AND xt.tagId IN %(tags)s""",
        params={"excluded": EXCLUDED_POST_TYPES, "tags": tuple(tags["id"].tolist())},
    )
    found, unreadable = match_images(images, names, acronyms, registered)
    searched = {"pages": int(pages["n"].iloc[0]), "images": int(images["id"].nunique())}
    print(render_report(catalog_path, names, acronyms, tags["name"].tolist(), found, shared, searched, unreadable))
    if args.json:
        result = {"searched": searched, "found": found, "unreadable": unreadable}
        args.json.write_text(json.dumps(result, indent=1, ensure_ascii=False) + "\n")


def match_images(
    images: pd.DataFrame, names: list[str], acronyms: list[str], registered: set[str]
) -> tuple[list[dict], list[dict]]:
    """(The images that name a source, the images that couldn't be checked because no text could be read in them)."""
    found, unreadable = [], []
    for _, rows in images.groupby("id"):
        first = rows.iloc[0]
        evidence = match_evidence(
            {"OCR text": first["extractedText"], "alt text": first["defaultAlt"], "filename": first["filename"]},
            names,
            acronyms,
        )
        places = [{"surface_id": r.gdocId, "slug": r.slug, "type": r.type} for r in rows.itertuples()]
        if not evidence:
            if not str(first["extractedText"] or "").strip() or pd.isna(first["extractedText"]):
                unreadable.append({"filename": first["filename"], "places": places})
            continue
        found.append(
            {
                "filename": first["filename"],
                "places": places,
                "size": f"{first['width']}×{first['height']}",
                "posts": ", ".join(
                    f"{r.slug} ({r.type}{', static-viz block' if r.block == 'static-viz' else ''})"
                    for r in rows.itertuples()
                ),
                "evidence": evidence,
                "pipeline": pipeline_for(first["filename"], first["filename"] in registered),
            }
        )
    return found, unreadable


def own_origins(origins: pd.DataFrame) -> tuple[pd.DataFrame, list[str]]:
    """The dataset's own origins, and the titles of the shared inputs left out (see `SHARED_ORIGIN_DATASETS`).
    `origins` has one row per origin, with the number of datasets whose variables carry it."""
    shared = origins["datasets"] > SHARED_ORIGIN_DATASETS
    left_out = [f"{row.title} ({row.producer})" for row in origins[shared].itertuples()]
    return origins[~shared], sorted(set(left_out))


def source_terms(values: list) -> tuple[list[str], list[str]]:
    """Split origin fields into full names (matched case-insensitively) and acronyms (whole words, case-sensitive)."""
    names, acronyms = set(), set()
    for value in values:
        if not isinstance(value, str) or not value.strip():
            continue
        for acronym in re.findall(r"\(([A-Z][A-Za-z0-9&-]{1,9})\)", value):
            acronyms.add(acronym)
        name = re.sub(r"\s*\([^)]*\)", "", value).strip()
        # A field that is itself an acronym ("WHO" in attribution_short) is matched as one, however short.
        if re.fullmatch(r"[A-Z][A-Z0-9&-]{1,9}", name):
            acronyms.add(name)
        elif len(name) >= MIN_NAME_LENGTH:
            names.add(name)
    return sorted(names), sorted(acronyms)


def match_evidence(texts: dict, names: list[str], acronyms: list[str]) -> str:
    """Return where and what matched, e.g. 'OCR text: "...Luxembourg Income Study (2026)..."', or '' when nothing did."""
    for where, text in texts.items():
        if not isinstance(text, str) or not text:
            continue
        patterns = [re.compile(re.escape(n), re.IGNORECASE) for n in names]
        if where == "filename":
            # Filenames use separators, not spaces; an acronym counts as a whole token ("LIS_p90..." but not "list").
            patterns += [re.compile(rf"(?<![A-Za-z0-9]){re.escape(a)}(?![A-Za-z0-9])", re.IGNORECASE) for a in acronyms]
        else:
            patterns += [re.compile(rf"\b{re.escape(a)}\b") for a in acronyms]
        for pattern in patterns:
            if m := pattern.search(text):
                start, end = max(0, m.start() - SNIPPET_RADIUS), m.end() + SNIPPET_RADIUS
                snippet = " ".join(text[start:end].split())
                return f'{where}: "…{snippet}…"'
    return ""


def pipeline_for(filename: str, is_registered: bool, steps_dir: Path = STATIC_STEPS_DIR) -> str:
    """Say what already rebuilds the image: a viz://static step that names it, a registered static viz, or nothing."""
    stem = Path(filename).stem
    steps = (
        sorted(
            {
                p.parent
                for p in steps_dir.rglob("*")
                if p.is_file() and (p.stem == stem or (p.suffix == ".py" and filename in p.read_text()))
            }
        )
        if steps_dir.is_dir()
        else []
    )
    parts = [
        f"viz://static step: {s.relative_to(paths.BASE_DIR) if s.is_relative_to(paths.BASE_DIR) else s}" for s in steps
    ]
    if is_registered:
        parts.append("registered static viz")
    return "; ".join(parts) or "none"


def render_report(
    catalog_path: str,
    names: list,
    acronyms: list,
    tags: list,
    found: list[dict],
    shared: list[str] | None = None,
    searched: dict[str, int] | None = None,
    unreadable: list[dict] | None = None,
) -> str:
    lines = [
        f"# Static images built from `{catalog_path}`",
        "",
        f"Source names: {', '.join(names) or '—'}. Acronyms: {', '.join(acronyms) or '—'}."
        + (
            f" Left out as inputs shared with many datasets: {', '.join(shared)} (`--term` adds one back)."
            if shared
            else ""
        ),
        f"Posts searched: published, tagged {', '.join(sorted(tags))}, excluding {', '.join(EXCLUDED_POST_TYPES)}.",
    ]
    if searched:
        lines.append(f"Looked at {searched['images']} image(s) on {searched['pages']} page(s).")
    lines.append("")
    not_checked = []
    if unreadable:
        not_checked = [
            "",
            f"## Not checked: no text could be read in them ({len(unreadable)})",
            "",
            "None of their text, alt text or filename names the source, and nothing was read from the picture: open the "
            "ones that look like charts.",
            "",
            *[f"- `{u['filename']}`: {', '.join(dict.fromkeys(p['slug'] for p in u['places']))}" for u in unreadable],
        ]
    if not found:
        none = "No static image in those posts names the dataset's source."
        return "\n".join([*lines, none, *not_checked])
    lines += ["| Image | Size | Placed in | Evidence | Pipeline |", "|---|---|---|---|---|"]
    for f in found:
        evidence = f["evidence"].replace("|", "\\|")
        lines.append(f"| `{f['filename']}` | {f['size']} | {f['posts']} | {evidence} | {f['pipeline']} |")
    return "\n".join([*lines, *not_checked])


if __name__ == "__main__":
    main()
