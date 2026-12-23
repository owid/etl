"""Guards for the `check-metadata-style` skill's scripts: what counts as a whitespace artifact, that each text is printed
once, which units are money, and which chart texts name a base year their indicator no longer has."""

import importlib.util
from pathlib import Path

import pytest
from owid.catalog import VariableMeta

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / ".claude/skills/check-metadata-style/scripts"


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / f"{name}.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


rendered_texts = _load("rendered_texts")
chart_price_base = _load("chart_price_base")


@pytest.mark.parametrize(
    "field, text, issue",
    [
        ("title", "Share of  children", True),
        ("title", "Share of children ", True),
        ("title", "Share of\nchildren", True),
        ("description_processing", "First paragraph.\n\nSecond paragraph.", False),
        ("description_processing", "First paragraph.\nSecond paragraph.", True),
        ("description_key[]", "Intro:\n\n- one\n- two", False),
        ("description_key[]", "First paragraph.\nSecond paragraph.", True),
        ("origins[].description", "Line one.\nLine two.", False),
    ],
)
def test_whitespace_issues(field, text, issue):
    assert rendered_texts.has_whitespace_issue(field, text) is issue


def test_fields_come_from_every_layer_and_empty_ones_are_left_out():
    meta = VariableMeta(title="Aid", unit="people", display={"name": "Aid given"}, description_key=["One.", "Two."])
    fields = rendered_texts.fields_of(meta)
    assert fields == {
        "title": "Aid",
        "unit": "people",
        "description_key[0]": "One.",
        "description_key[1]": "Two.",
        "display.name": "Aid given",
    }


def test_a_shared_text_is_printed_once_with_its_count():
    rows = [{"table": "t", "variable": f"v{n}", "fields": {"description_short": "Same text."}} for n in range(5)]
    text = rendered_texts.report(rows)
    assert text.count("Same text.") == 1 and '"indicators": 5' in text
    assert "STRINGS: 1 distinct texts in 5 indicators" in text


def test_money_is_judged_on_the_unit_grapher_shows():
    rows = [
        {"table": "t", "variable": "a", "fields": {"unit": "million SEK"}},
        {"table": "t", "variable": "b", "fields": {"unit": "people", "display.unit": "constant 2024 US$"}},
        {"table": "t", "variable": "c", "fields": {"unit": "SDP units"}},
    ]
    text = rendered_texts.report(rows)
    assert "MONEY INDICATORS: 2" in text and "t.a: unit='million SEK'" in text
    assert "t.b: unit='constant 2024 US$'" in text and "display overrides unit='people'" in text


def test_a_chart_text_with_a_base_year_its_indicator_no_longer_has():
    texts = {"aid#net": "constant 2024 US$ | $ | Net aid", "aid#donors": "donors"}

    def chart(note, path="grapher/agency/2025/aid/aid#net", published=1):
        # A NULL reads back as NaN.
        return {
            "id": 1,
            "slug": "aid",
            "published": published,
            "path": path,
            "title": float("nan"),
            "subtitle": None,
            "note": note,
        }

    assert chart_price_base.findings([chart("In constant 2023 US$.")], texts) == [
        "- aid (id 1) says 2023; `aid#net` is in 2024"
    ]
    assert "draft" in chart_price_base.findings([chart("In constant 2023 US$.", published=0)], texts)[0]
    assert chart_price_base.findings([chart("In constant 2024 US$.")], texts) == []
    # The other year belongs to another indicator of the chart.
    assert chart_price_base.findings([chart("GDP in 2021 international-$, aid in constant 2024 US$.")], texts) == []
    assert chart_price_base.findings([chart("In constant 2023 US$.", path="grapher/a/b/aid/aid#donors")], texts) == []
    assert chart_price_base.render([chart("Plain.")], texts) == "PRICE BASE: 0 mismatch(es) in the text of 1 chart(s)"


def test_base_years_need_a_price_word():
    years = chart_price_base.base_years
    assert years("in 2021 international-$, or 2017 prices; in 2023 it grew") == {"2021", "2017"}


def test_sentences_that_name_a_country_a_year_or_a_figure_are_listed():
    texts = [
        ("description_key[]", "Some donors, such as Norway before 2018, don't report it. Others do."),
        ("description_short", "Share of children under 5 who are stunted."),
        ("description_key[]", "The target is 0.7% of income. See [the rules](https://agency.example/2019/rules)."),
        ("origins[].description", "The agency published it in 2020."),
    ]
    found = rendered_texts.sentences_that_can_go_stale(texts, ["Norway", "Niger"])
    assert [named for _, _, named in found] == [["Norway", "2018"], ["0.7%"]]
    assert found[0][1] == "Some donors, such as Norway before 2018, don't report it."


def test_the_report_says_when_countries_could_not_be_checked():
    assert "Countries not checked" in rendered_texts.report([], [])
    assert "Countries not checked" not in rendered_texts.report([], ["Norway"])
