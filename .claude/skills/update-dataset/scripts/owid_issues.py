"""Find and read the scheduled-issue workflows in the user's owid-issues checkout (steps 0 and 6d).

The checkout is `OWID_ISSUES_DIR` in the etl repo's `.env`. Workflows are searched in widening circles, since the
filename convention (`update-<namespace>-<short_name>.yml`) is loosely followed: the exact name, then a fuzzy filename
match, then the files whose content names the dataset. A group workflow covering several datasets is found by the
content search like any other.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml
from run_state import ROOT

WORKFLOWS = Path(".github/workflows")
# A workflow file needs one of these extensions, or GitHub Actions ignores it.
EXTENSIONS = (".yml", ".yaml")


@dataclass
class Workflow:
    path: Path
    matched_by: str  # "exact name", "filename", or "content"
    cron: list[str] = field(default_factory=list)
    title: str | None = None
    body: str | None = None
    assignees: str | None = None
    problems: list[str] = field(default_factory=list)


def env_value(name: str, env_file: Path = ROOT / ".env") -> str | None:
    """A value from the etl repo's `.env`, quotes stripped, or None when it isn't set."""
    if not env_file.exists():
        return None
    for line in env_file.read_text().splitlines():
        key, sep, value = line.partition("=")
        if sep and key.strip() == name:
            return value.strip().strip("\"'") or None
    return None


def issues_dir() -> Path | None:
    value = env_value("OWID_ISSUES_DIR")
    return Path(value).expanduser() if value else None


def find_workflows(checkout: Path, namespace: str, short_name: str, title_words: list[str] = ()) -> list[Workflow]:
    """The workflows that may cover the dataset, the closest match first."""
    folder = checkout / WORKFLOWS
    files = sorted(p for p in folder.iterdir() if p.is_file() and p.name.startswith("update"))
    found: dict[Path, str] = {}

    exact = {f"update-{namespace}-{short_name}{ext}" for ext in EXTENSIONS}
    for p in files:
        if p.name in exact:
            found[p] = "exact name"

    # Hyphens and underscores are interchangeable in filenames; title words catch `update-gallup-ai-indicator.yml`.
    def words(text: str) -> set[str]:
        return {w for w in re.split(r"[-_.\s]+", text.lower()) if len(w) > 2} - {"update", "yml", "yaml", "data"}

    wanted = words(short_name) | words(" ".join(title_words))
    for p in files:
        if p not in found and wanted and words(short_name) <= words(p.name):
            found[p] = "filename"

    pattern = re.compile(rf"(?<![\w]){re.escape(short_name)}(?![\w])", re.I)
    for p in files:
        if p not in found and pattern.search(p.read_text(errors="replace")):
            found[p] = "content"

    return [read_workflow(p, how) for p, how in found.items()]


def read_workflow(path: Path, matched_by: str = "") -> Workflow:
    workflow = Workflow(path=path, matched_by=matched_by)
    if path.suffix not in EXTENSIONS:
        workflow.problems.append("no .yml/.yaml extension, so GitHub Actions ignores the file")
    text = path.read_text(errors="replace")
    try:
        data = yaml.safe_load(text) or {}
    except yaml.YAMLError as e:
        workflow.problems.append(f"doesn't parse as YAML ({e})")
        return workflow
    # YAML 1.1 reads the bare key `on` as the boolean True.
    triggers = data.get("on", data.get(True)) or {}
    schedule = triggers.get("schedule") if isinstance(triggers, dict) else None
    workflow.cron = [
        str(entry["cron"]).strip() for entry in schedule or [] if isinstance(entry, dict) and "cron" in entry
    ]
    for job in (data.get("jobs") or {}).values():
        for step in job.get("steps") or []:
            settings = step.get("with") or {}
            if "title" in settings or "body" in settings:
                workflow.title = settings.get("title")
                workflow.body = settings.get("body")
                workflow.assignees = settings.get("assignees")
    if not workflow.cron:
        workflow.problems.append("no cron schedule")
    return workflow


def body_problems(body: str | None, short_names: list[str]) -> list[str]:
    """What the issue body lacks: the `/update-dataset` pointer naming every dataset, without a version; and what it
    shouldn't carry: a generic to-do list that duplicates the skill."""
    if not body:
        return ["no issue body"]
    problems = []
    command = re.search(r"/update-dataset((?:\s+[\w-]+)+)", body)
    if not command and "/update-climate-data" not in body:
        problems.append("no `/update-dataset <short_name>` command")
    elif command:
        named = command.group(1).split()
        missing = [s for s in short_names if s not in named]
        if missing:
            problems.append(f"the command doesn't name {', '.join(missing)}")
    if re.search(r"/\d{4}-\d{2}-\d{2}/", body):
        problems.append("names a dataset version, which goes stale")
    generic = [
        line.strip()
        for line in body.splitlines()
        if re.match(r"\s*[-*]\s*\[[ x]\]", line)
        and re.search(r"import the latest|announce|data-updates-comms|run the etl|update the snapshot", line, re.I)
    ]
    if generic:
        problems.append(f"a generic checklist that duplicates the skill ({len(generic)} item(s), e.g. {generic[0]!r})")
    return problems
