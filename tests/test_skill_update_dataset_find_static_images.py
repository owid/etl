"""Guards for the `update-dataset` skill's `find_static_images.py` script.

Nothing under `.claude/` is linted or collected by CI, so these tests pin the matching rules the static-image check
depends on: which origin fields become names and acronyms, what counts as a match, and how an existing pipeline is
reported. All names and files are fictional.
"""

import importlib.util
from pathlib import Path

RELATIVE = Path(".claude/skills/update-dataset/scripts/find_static_images.py")


def _load_module():
    for directory in [Path(__file__).resolve(), *Path(__file__).resolve().parents]:
        candidate = directory / RELATIVE
        if candidate.is_file():
            spec = importlib.util.spec_from_file_location("find_static_images", candidate)
            assert spec and spec.loader
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            return module
    raise AssertionError(f"could not locate {RELATIVE} from {__file__}")


fsi = _load_module()


def test_source_terms_splits_names_and_acronyms():
    names, acronyms = fsi.source_terms(
        ["Example Income Survey (EIS)", "Example Income Survey", None, "", "Ab", "Other Producer (OP-2)"]
    )
    assert names == ["Example Income Survey", "Other Producer"]
    assert acronyms == ["EIS", "OP-2"]


def test_match_evidence_names_are_case_insensitive():
    evidence = fsi.match_evidence(
        {"OCR text": "Data source: example income survey (2026)"}, ["Example Income Survey"], []
    )
    assert evidence.startswith("OCR text:")
    assert "example income survey" in evidence


def test_match_evidence_acronyms_are_whole_words_and_case_sensitive():
    texts = {"OCR text": "a list of displays", "alt text": "Elsewhere in the eis data"}
    assert fsi.match_evidence(texts, [], ["EIS"]) == ""
    assert fsi.match_evidence({"OCR text": "Source: EIS (2026)"}, [], ["EIS"]).startswith("OCR text:")


def test_match_evidence_filename_tokens():
    assert fsi.match_evidence({"filename": "EIS_p90_p10_desktop.png"}, [], ["EIS"]).startswith("filename:")
    assert fsi.match_evidence({"filename": "eis-gini.png"}, [], ["EIS"]).startswith("filename:")
    assert fsi.match_evidence({"filename": "theisland-map.png"}, [], ["EIS"]) == ""


def test_match_evidence_none_when_no_text():
    assert fsi.match_evidence({"OCR text": None, "alt text": "", "filename": "chart.png"}, ["Example"], ["EX"]) == ""


def test_pipeline_for(tmp_path):
    step = tmp_path / "example" / "2001-01-01"
    step.mkdir(parents=True)
    (step / "my_chart.py").write_text('"""Uploaded as `published-chart.png`."""\n')
    (step / "other_chart.svg").write_text("<svg/>")
    assert fsi.pipeline_for("published-chart.png", False, steps_dir=tmp_path).startswith("viz://static step:")
    assert fsi.pipeline_for("other_chart.png", False, steps_dir=tmp_path).startswith("viz://static step:")
    assert fsi.pipeline_for("unrelated.png", True, steps_dir=tmp_path) == "registered static viz"
    assert fsi.pipeline_for("unrelated.png", False, steps_dir=tmp_path) == "none"


def test_render_report_empty_and_escaping():
    empty = fsi.render_report("ns/v/d", ["Example"], [], ["Topic"], [])
    assert "No static image" in empty
    report = fsi.render_report(
        "ns/v/d",
        ["Example"],
        ["EX"],
        ["Topic"],
        [
            {
                "filename": "a.png",
                "size": "1×1",
                "posts": "p (article)",
                "evidence": 'OCR text: "a | b"',
                "pipeline": "none",
            }
        ],
    )
    assert "a \\| b" in report


def test_source_terms_keeps_standalone_acronyms():
    # A short acronym given on its own (as in attribution_short) is kept, and matched as a whole word.
    names, acronyms = fsi.source_terms(["EX", "Example Organization", "UN"])
    assert names == ["Example Organization"]
    assert acronyms == ["EX", "UN"]
    assert fsi.match_evidence({"OCR text": "Source: EX (2026)"}, names, acronyms).startswith("OCR text:")
    assert fsi.match_evidence({"OCR text": "an example text"}, [], ["EX"]) == ""


def test_origins_shared_with_many_datasets_are_not_the_datasets_own_source():
    import pandas as pd

    origins = pd.DataFrame(
        {
            "producer": ["Example Aid Agency", "Various sources"],
            "attributionShort": ["EAA", None],
            "title": ["Aid statistics", "Population"],
            "datasets": [3, 480],
        }
    )
    own, shared = fsi.own_origins(origins)
    # "Population" would match images that have nothing to do with the dataset.
    assert own["title"].tolist() == ["Aid statistics"] and shared == ["Population (Various sources)"]
    report = fsi.render_report("ns/2026/aid", ["Aid statistics"], ["EAA"], ["Aid"], [], shared)
    assert "Left out as inputs shared with many datasets: Population (Various sources)" in report
