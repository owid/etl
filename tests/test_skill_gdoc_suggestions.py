"""Tests for the `map-explorer-to-mdim` skill's `gdoc_suggestions.py`.

Nothing under `.claude/` is collected by any other test, so a link the script silently fails to
swap only shows up when someone notices an old explorer link left in a published article.
"""

import importlib.util
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / ".claude/skills/map-explorer-to-mdim/scripts/gdoc_suggestions.py"

OLD = "https://ourworldindata.org/explorers/democracy?Dataset=V-Dem&Metric=%C2%ADElectoral+democracy"
NEW = "https://ourworldindata.org/grapher/democracy?dataset=vdem&metric=electoral_democracy"
BARE_OLD = "https://ourworldindata.org/explorers/democracy"
BARE_NEW = "https://ourworldindata.org/grapher/democracy"


@pytest.fixture(scope="module")
def gs():
    spec = importlib.util.spec_from_file_location("gdoc_suggestions", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def run(text, start=1, link=None, suggested=False):
    """A paragraph element holding one text run."""
    tr = {"content": text, "textStyle": {"link": {"url": link}} if link else {}}
    if suggested:
        tr["suggestedTextStyleChanges"] = {"s1": {}}
    return {"startIndex": start, "endIndex": start + len(text), "textRun": tr}


def doc(*elements, footnotes=None):
    """A one-tab doc with one paragraph of `elements`, and optional footnotes {id: [elements]}."""
    tab = {"body": {"content": [{"paragraph": {"elements": list(elements)}}]}}
    if footnotes:
        tab["footnotes"] = {fid: {"content": [{"paragraph": {"elements": els}}]} for fid, els in footnotes.items()}
    return {"tabs": [{"tabProperties": {"tabId": "t.0"}, "documentTab": tab}]}


def kinds(log, kind):
    return [e for e in log if e["kind"] == kind]


def test_link_spelled_differently_from_the_scan_is_swapped(gs):
    # Google holds the decoded soft hyphen, the scan the percent-encoded one; plus www. and http.
    google = "http://www.ourworldindata.org/explorers/democracy?Dataset=V-Dem&Metric=­Electoral+democracy"
    requests, log = gs.build_requests(doc(run("electoral democracy", link=google)), {OLD: NEW})
    assert [r["updateTextStyle"]["textStyle"]["link"]["url"] for r in requests] == [NEW]
    assert not kinds(log, "unmatched")


def test_url_at_the_end_of_a_sentence_is_swapped(gs):
    requests, log = gs.build_requests(doc(run(f"See {BARE_OLD}. Then more.\n")), {BARE_OLD: BARE_NEW})
    assert [e["new"] for e in kinds(log, "text")] == [BARE_NEW]
    assert requests[0]["insertText"]["text"] == BARE_NEW


def test_url_inside_a_longer_url_is_left_alone(gs):
    _, log = gs.build_requests(doc(run(f"{OLD}\n")), {BARE_OLD: BARE_NEW})
    assert not kinds(log, "text")
    # It is still an explorer link the references don't cover.
    assert kinds(log, "unmatched")


def test_linked_run_with_text_around_the_url_links_all_of_it_to_the_new_url(gs):
    requests, _ = gs.build_requests(doc(run(f"see {BARE_OLD} here", link=BARE_OLD)), {BARE_OLD: BARE_NEW})
    restyle, insert, restyle_inserted, delete = requests
    assert restyle["updateTextStyle"]["range"] == {
        "startIndex": 1,
        "endIndex": 1 + len(f"see {BARE_OLD} here"),
        "tabId": "t.0",
    }
    assert restyle["updateTextStyle"]["textStyle"]["link"]["url"] == BARE_NEW
    assert insert["insertText"]["text"] == BARE_NEW
    assert restyle_inserted["updateTextStyle"]["textStyle"]["link"]["url"] == BARE_NEW
    assert "deleteContentRange" in delete


def test_guided_chart_link_showing_its_url_keeps_the_prefix(gs):
    requests, _ = gs.build_requests(doc(run(BARE_OLD, link=f"#guide:{BARE_OLD}")), {BARE_OLD: BARE_NEW})
    targets = [r["updateTextStyle"]["textStyle"]["link"]["url"] for r in requests if "updateTextStyle" in r]
    assert targets == [f"#guide:{BARE_NEW}", f"#guide:{BARE_NEW}"]


def test_footnote_links_are_swapped_in_their_segment(gs):
    d = doc(run("Body.\n"), footnotes={"kix.fn1": [run("source", start=0, link=OLD)]})
    requests, _ = gs.build_requests(d, {OLD: NEW})
    assert requests[0]["updateTextStyle"]["range"]["segmentId"] == "kix.fn1"


def test_occurrence_in_an_open_suggestion_is_reported(gs):
    requests, log = gs.build_requests(doc(run("text", link=OLD, suggested=True)), {OLD: NEW})
    assert requests == []
    assert [e["old"] for e in kinds(log, "skipped")] == [OLD]


def test_explorer_link_missing_from_the_references_is_reported(gs):
    other = "https://ourworldindata.org/explorers/democracy?Dataset=Lexical"
    _, log = gs.build_requests(doc(run("lexical", link=other), run(" and text", start=8)), {OLD: NEW})
    assert [e["old"] for e in kinds(log, "unmatched")] == [other]


def test_text_edits_run_from_the_end_of_the_doc(gs):
    d = doc(run(f"{BARE_OLD} ", start=1), run(f"{BARE_OLD}\n", start=1 + len(BARE_OLD) + 1))
    requests, _ = gs.build_requests(d, {BARE_OLD: BARE_NEW})
    inserts = [r["insertText"]["location"]["index"] for r in requests if "insertText" in r]
    assert inserts == sorted(inserts, reverse=True)


CHART_OLD = "https://ourworldindata.org/grapher/education-spending-gdp?tab=chart"
CHART_NEW = "https://ourworldindata.org/grapher/education-spending?level=all&tab=chart"


def test_chart_links_are_swapped_and_other_charts_are_left_alone(gs):
    other = "https://ourworldindata.org/grapher/education-spending-gdp-per-capita"
    requests, log = gs.build_requests(doc(run(f"{CHART_OLD}\n{other}\n")), {CHART_OLD: CHART_NEW})
    assert [e["new"] for e in kinds(log, "text")] == [CHART_NEW]
    assert not kinds(log, "unmatched")


def test_chart_link_with_colliding_params_is_reported_not_swapped(gs, tmp_path):
    csv_path = tmp_path / "references.csv"
    csv_path.write_text(
        "doc_edit_url,old_url,replacement_url,param_collisions\n"
        f"https://docs.google.com/document/d/abc/edit,{CHART_OLD},{CHART_NEW},level\n"
        f",{CHART_OLD},{CHART_NEW},\n"
    )
    refs = gs.load_references(csv_path)
    assert [r["new_url"] for r in refs] == [None]
    sources = gs.source_paths(r["old_url"] for r in refs)
    requests, log = gs.build_requests(doc(run(f"{CHART_OLD}\n")), {}, sources)
    assert not requests
    assert [e["old"] for e in kinds(log, "unmatched")] == ["grapher/education-spending-gdp"]
