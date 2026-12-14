"""Guards for the doc checker skills use to keep a split or a reworded skill complete (`verify_docs.py`).

Nothing under `.claude/` is linted or collected by CI, so these tests pin what the checker's verdicts depend on: which
sibling-skill lines count as pointers into a skill, that a pointer to a missing step or section is reported, that
links inside code are examples rather than links, and that a checklist item's id is not content.
"""

import importlib.util
from pathlib import Path

import pytest

RELATIVE = Path(".claude/skills/create-static-viz/scripts/verify_docs.py")


def _load_module():
    for directory in [Path(__file__).resolve(), *Path(__file__).resolve().parents]:
        candidate = directory / RELATIVE
        if candidate.is_file():
            spec = importlib.util.spec_from_file_location("verify_docs", candidate)
            assert spec and spec.loader
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            return module
    raise AssertionError(f"could not locate {RELATIVE} from {__file__}")


verify_docs = _load_module()
REPO = next(d for d in Path(__file__).resolve().parents if (d / RELATIVE).is_file())


@pytest.mark.parametrize(
    "line, expected",
    [
        ("Run it as in `/fake-update` §5c.", [("step", "5c")]),
        ("Called from `/fake-update` step 7 (author side).", [("step", "7")]),
        ("Mirrors `/fake-update` steps: step 1a-bis and §5b-bis.", [("step", "1a-bis"), ("step", "5b-bis")]),
        (
            "This points into [`/fake-update`](../fake-update/SKILL.md)'s sections (§6b, §6c).",
            [("step", "6b"), ("step", "6c")],
        ),
        ('The procedure is in `/fake-update` § "Removing the old version".', [("title", "Removing the old version")]),
        ('Example in `/fake-update` "Downstream dependency check".', [("title", "Downstream dependency check")]),
    ],
)
def test_pointers_are_found_after_a_mention_of_the_skill(line, expected):
    assert verify_docs.pointers(line, "fake-update") == expected


@pytest.mark.parametrize(
    "line",
    [
        "Run `/fake-update` first. Then see §5c of this skill.",  # a new sentence
        "Called from `/fake-update` (author side) and `/fake-review` §8d (reviewer side).",  # another skill
        "Called from `/fake-update` (author side) and [`/fake-review`](../fake-review/SKILL.md) §8d.",
        "This skill's own §5c and step 7.",  # no mention at all
    ],
)
def test_a_step_after_another_sentence_or_skill_is_not_a_pointer(line):
    assert verify_docs.pointers(line, "fake-update") == []


def test_a_link_inside_code_is_an_example():
    text = "See [the guide](real.md) and `[label](example.md)`.\n```\n[fenced](also-example.md)\n```\n"
    assert verify_docs.LINK.findall(verify_docs.prose(text)) == [("the guide", "real.md")]


def test_a_checklist_items_id_is_not_content():
    assert verify_docs.normalize("- [ ] [5c] Run the audit") == verify_docs.normalize("- [ ] Run the audit")


def _skills(tmp_path, own: str, sibling: str) -> Path:
    skill = tmp_path / "skills" / "fake-update"
    (skill / "reference").mkdir(parents=True)
    (skill / "SKILL.md").write_text("# Fake update\n\nSee [the steps](reference/steps.md).\n")
    (skill / "reference" / "steps.md").write_text(own)
    (tmp_path / "skills" / "fake-review").mkdir()
    (tmp_path / "skills" / "fake-review" / "SKILL.md").write_text(sibling)
    return skill


def test_a_pointer_to_a_missing_step_or_section_is_reported(tmp_path):
    own = "## 5c) Harmonization audit\n\nText.\n\n## Removing the old version\n\nText.\n"
    sibling = (
        "Run `/fake-update` §5c first.\n"
        "Then `/fake-update` step 9.\n"
        'And `/fake-update` § "Removing the old version".\n'
        'And `/fake-update` § "A section that was retitled".\n'
    )
    findings = verify_docs.check_pointers(_skills(tmp_path, own, sibling))
    assert findings == [
        "pointer: fake-review/SKILL.md:2 names step 9, which fake-update doesn't have",
        'pointer: fake-review/SKILL.md:4 names "A section that was retitled", which fake-update doesn\'t have',
    ]


def test_step_pointers_are_not_checked_in_a_skill_that_numbers_steps_another_way(tmp_path):
    own = "### 5. Snapshot fields\n\nText.\n"
    sibling = "Compared at `/fake-update` §5 and step 9.\n"
    assert verify_docs.check_pointers(_skills(tmp_path, own, sibling)) == []


def test_every_pointer_into_update_dataset_resolves():
    skills = REPO / ".claude/skills"
    found = [
        pointer
        for f in skills.rglob("*.md")
        if "update-dataset" not in f.parts
        for line in f.read_text().split("\n")
        for pointer in verify_docs.pointers(line, "update-dataset")
    ]
    assert len(found) > 50, "the sibling skills point into update-dataset far more often than this"
    assert verify_docs.check_pointers(skills / "update-dataset") == []
