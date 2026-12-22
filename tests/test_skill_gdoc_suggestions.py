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


def test_run_without_a_start_index_is_read_as_starting_at_zero(gs):
    # The API leaves out a zero index, as at the start of a footnote.
    element = run(f"{BARE_OLD}\n", start=0)
    del element["startIndex"]
    requests, _ = gs.build_requests(doc(element), {BARE_OLD: BARE_NEW})
    assert requests[-1]["deleteContentRange"]["range"]["startIndex"] == 0


def test_url_that_is_both_the_link_and_the_text_counts_as_one_change(gs):
    embed = run(f"url: {BARE_OLD}\n", link=BARE_OLD)
    link = run("see this", start=100, link=BARE_OLD)
    _, log = gs.build_requests(doc(embed, link), {BARE_OLD: BARE_NEW})
    assert gs.summarize(log) == {"url": 1, "link": 1}


def test_same_url_twice_in_one_run_counts_as_two_changes(gs):
    linked = run(f"{BARE_OLD} or {BARE_OLD}\n", link=BARE_OLD)
    plain = run(f"{BARE_OLD} and {BARE_OLD}\n", start=200)
    _, log = gs.build_requests(doc(linked, plain), {BARE_OLD: BARE_NEW})
    assert gs.summarize(log) == {"prose": 4}


def test_unmatched_links_twice_in_one_run_count_as_two(gs):
    other = "https://ourworldindata.org/explorers/democracy-other"
    element = run(f"{other} and {other}\n", link=other)
    _, log = gs.build_requests(doc(element), {BARE_OLD: BARE_NEW}, {"explorers/democracy-other"})
    assert gs.count_places(kinds(log, "unmatched")) == 2


def test_front_matter_url_is_named_after_its_key(gs):
    _, log = gs.build_requests(doc(run(f"grapher-url: {BARE_OLD}\n")), {BARE_OLD: BARE_NEW})
    assert gs.summarize(log) == {"grapher-url": 1}


def test_suggestions_already_in_the_doc_are_counted(gs):
    assert gs.open_suggestions(doc(run("text", suggested=True), run("more", start=10))) == 1


TABLE_SCRIPT = SCRIPT.with_name("suggestions_table.py")


@pytest.fixture(scope="module")
def table():
    spec = importlib.util.spec_from_file_location("suggestions_table", TABLE_SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def summary(doc_id, title, doc_type, changes, open_suggestions=0, unmatched=0):
    return {
        "documentId": doc_id,
        "summary": {
            "title": title,
            "type": doc_type,
            "changes": changes,
            "openSuggestions": open_suggestions,
            "skipped": 0,
            "unmatched": unmatched,
            "notFound": 0,
        },
    }


def test_table_groups_docs_by_page_type_and_puts_the_most_changes_first(table):
    out = table.build_table(
        [
            summary("a", "One link", "article", {"link": 1}),
            summary("b", "DI", "data-insight", {"grapher-url": 1, "link": 1}),
            summary("c", "Many links", "article", {"link": 3}, open_suggestions=2),
            summary("d", "Poverty", "topic-page", {"link": 1}, unmatched=2),
        ]
    ).splitlines()
    assert out[0] == "All 4 docs (7 changes):"
    rows = [line.split(" | ")[0].removeprefix("| ") for line in out[4:]]
    assert rows == [
        "**Topic pages and homepage**",
        "[Poverty](https://docs.google.com/document/d/d/edit)",
        "**Articles**",
        '[Many links](https://docs.google.com/document/d/c/edit) (don\'t "Accept all")',
        "[One link](https://docs.google.com/document/d/a/edit)",
        "**Data insights**",
        "[DI](https://docs.google.com/document/d/b/edit)",
    ]
    assert "1 link (2 to swap by hand)" in out[5]
    assert "1 link, 1 `grapher-url`" in out[-1]


def test_block_url_written_without_a_space_is_swapped(gs):
    requests, log = gs.build_requests(
        doc(run(f"url:{BARE_OLD}?tab=map\n")), {f"{BARE_OLD}?tab=map": f"{BARE_NEW}?tab=map"}
    )
    assert [e["new"] for e in kinds(log, "text")] == [f"{BARE_NEW}?tab=map"]
    assert requests[-1]["deleteContentRange"]["range"]["startIndex"] == 1 + len("url:")


def test_chart_in_an_all_charts_block_is_not_reported_for_a_hand_swap(gs):
    chart = "https://ourworldindata.org/grapher/share-of-population-in-extreme-poverty"
    paragraphs = ["{.all-charts}\n", "[.top]\n", f"url: {chart}\n", "[]\n", "{}\n", f"see {chart}\n"]
    content, start = [], 1
    for text in paragraphs:
        content.append({"paragraph": {"elements": [run(text, start=start)]}})
        start += len(text)
    d = {"tabs": [{"tabProperties": {"tabId": "t.0"}, "documentTab": {"body": {"content": content}}}]}
    _, log = gs.build_requests(d, {}, {"grapher/share-of-population-in-extreme-poverty"})
    assert [e["text"] for e in kinds(log, "all-charts")] == [f"url: {chart}\n"]
    assert [e["text"] for e in kinds(log, "unmatched")] == [f"see {chart}\n"]
