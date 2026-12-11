"""The digest's message shape and who each finding gets addressed to."""

import json
from datetime import date, timedelta

import pandas as pd

from apps.chart_critic import digest


def _result(slug: str, kind: str, claim: str = "Something is off") -> dict:
    return {
        "slug": slug,
        "views": 3650,
        "cost": 0.01,
        "status": "ok",
        "summary": f"title: Chart {slug}",
        "issues": [
            {
                "severity": "medium",
                "kind": kind,
                "confidence": "high",
                "claim": claim,
                "evidence": "The 1913 value is 104.2.",
                "reader_impact": "A reader would read an impossible share as real.",
            }
        ],
    }


def _format(results: list[dict], facts: dict) -> list[digest.DigestMessage]:
    return digest.format_slack(
        digest.new_findings(results, {}, facts),
        reviewed=len(results),
        candidates=len(results),
        facts=facts,
        model="claude-opus-5",
    )


def test_one_message_per_finding_after_the_lead():
    results = [_result("a", "chart", "Claim A"), _result("b", "chart", "Claim B")]
    messages = _format(results, {})
    assert len(messages) == 3
    assert "reviewed 2, 2 worth a look" in messages[0].text
    assert "Claim A" in messages[1].text and "Claim B" not in messages[1].text


def test_no_findings_is_no_messages():
    assert digest.format_slack([], reviewed=5, candidates=5) == []


def test_a_finding_shows_the_chart_at_the_view_the_claim_is_about():
    """The picture is what a reader adjudicates the claim against, so it must be the finding's
    own view — the thumbnail endpoint honours the same query parameters the link carries."""
    result = _result("a", "chart")
    result["issues"][0]["url"] = "https://ourworldindata.org/grapher/a?country=~GBR&tab=chart"
    (_, message) = _format([result], {})
    assert "https://ourworldindata.org/grapher/a.png?country=~GBR&tab=chart" in message.text


def test_the_evidence_is_posted_in_the_finding_s_thread():
    """Not in the message: the parent is the decision, the reply is the argument."""
    (_, message) = _format([_result("a", "chart")], {})
    assert "The 1913 value is 104.2." not in message.text
    (reply,) = message.thread
    assert "The 1913 value is 104.2." in reply
    assert "A reader would read an impossible share as real." in reply
    # Per-finding provenance, which a lead message posted once cannot carry.
    assert "high confidence" in reply and "claude-opus-5" in reply


def test_a_finding_names_the_last_editor():
    facts = {"a": {"chart_id": 1, "indicators": [], "editor_mention": "<@U1>"}}
    (_, message) = _format([_result("a", "chart")], facts)
    assert "<@U1>   ·   _You last edited this chart._" in message.text
    # The ask and the mention share a line near the top, not the footer.
    assert message.text.splitlines().index(digest.ASK + "   <@U1>   ·   _You last edited this chart._") == 1


def test_a_data_finding_is_addressed_to_the_data_s_owners():
    """The last editor of a chart is often someone who migrated it in bulk; the owner of the
    indicator is who can fix it, so they are asked and the editor is only named."""
    facts = {
        "a": {
            "chart_id": 1,
            "indicators": [],
            "editor_mention": "<@U1>",
            "editor_name": "Lucas Rodés-Guirao",
            "owner_mentions": ["<@U2>", "<@U3>"],
        }
    }
    (_, message) = _format([_result("a", "data")], facts)
    expected = (
        digest.ASK + "   <@U2>, <@U3>   ·   _You own the data behind this chart. Lucas Rodés-Guirao last edited it._"
    )
    assert message.text.splitlines()[1] == expected
    assert "<@U1>" not in message.text


def test_an_owner_who_also_edited_the_chart_is_not_told_so_twice():
    facts = {
        "a": {
            "chart_id": 1,
            "indicators": [],
            "editor_mention": "<@U2>",
            "editor_name": None,
            "owner_mentions": ["<@U2>"],
        }
    }
    (_, message) = _format([_result("a", "data")], facts)
    assert message.text.splitlines()[1] == digest.ASK + "   <@U2>   ·   _You own the data behind this chart._"


def test_a_chart_finding_still_goes_to_the_last_editor():
    """A chart-level defect is in the chart's own config or text, which the edit put there."""
    facts = {
        "a": {
            "chart_id": 1,
            "indicators": [],
            "editor_mention": "<@U1>",
            "editor_name": "X",
            "owner_mentions": ["<@U2>"],
        }
    }
    (_, message) = _format([_result("a", "chart")], facts)
    assert "<@U1>   ·   _You last edited this chart._" in message.text
    assert "<@U2>" not in message.text


def test_a_data_finding_without_owners_falls_back_to_the_last_editor():
    facts = {"a": {"chart_id": 1, "indicators": [], "editor_mention": "<@U1>", "owner_mentions": []}}
    (_, message) = _format([_result("a", "data")], facts)
    assert "<@U1>   ·   _You last edited this chart._" in message.text


def _dimensions(*rows: tuple[str, int, int, list[str] | None]):
    return pd.DataFrame(
        [
            {"property": p, "dimensionOrder": o, "datasetId": d, "owners": json.dumps(w) if w is not None else None}
            for p, o, d, w in rows
        ]
    )


# Active grapher accounts, as `users` holds them: names as typed, not canonical.
PEOPLE = pd.DataFrame(
    [
        ("Mojmir Vinkler", "mojmir@x.org"),
        ("Pablo Rosado", "pablo@x.org"),
        ("Fiona Spooner", "fiona@x.org"),
        ("Tuna Acisu", "tuna@x.org"),
        ("Hannah Ritchie", "hannah@x.org"),
    ],
    columns=["fullName", "email"],
)
EMAILS = digest._data_team_emails(PEOPLE)


def test_only_the_data_team_counts_as_owners():
    """`owners` also lists the original creators of backported datasets, who still have accounts
    but do not maintain the data; and the canonical "Mojmír" matches the account "Mojmir"."""
    assert EMAILS["Mojmír Vinkler"] == "mojmir@x.org"
    assert "Hannah Ritchie" not in EMAILS
    group = _dimensions(("y", 0, 1, ["Hannah Ritchie", "Tuna Acisu"]), ("y", 1, 2, ["Hannah Ritchie"]))
    assert digest._owners(group, EMAILS) == [{"name": "Tuna Acisu", "email": "tuna@x.org"}]


def test_owners_skip_the_datasets_that_only_colour_or_size_the_chart():
    """Regions colours most maps and Population sizes most scatters; their owner is not who a
    finding about the plotted data is for."""
    group = _dimensions(
        ("color", 0, 1, ["Pablo Rosado"]),
        ("size", 0, 2, ["Pablo Rosado"]),
        ("y", 0, 3, ["Fiona Spooner", "Tuna Acisu"]),
    )
    assert digest._owners(group, EMAILS) == [{"name": "Fiona Spooner", "email": "fiona@x.org"}]


def test_owners_take_the_first_current_owner_of_each_dataset_in_plot_order():
    group = _dimensions(
        ("x", 0, 1, ["Tuna Acisu"]),
        ("y", 1, 2, ["Lars Yencken", "Mojmír Vinkler"]),  # an owner no longer on the data team
        ("y", 0, 3, ["Fiona Spooner"]),
        ("y", 2, 4, ["Pablo Rosado"]),
    )
    # y before x, by dimension order, and capped.
    assert [o["name"] for o in digest._owners(group, EMAILS)] == ["Fiona Spooner", "Mojmír Vinkler"]
    assert digest._owners(group, EMAILS)[1]["email"] == "mojmir@x.org"


def test_a_dataset_without_owners_contributes_nobody():
    group = _dimensions(("y", 0, 1, None), ("y", 1, 2, []))
    assert digest._owners(group, EMAILS) == []


def test_owners_are_named_in_any_sweep():
    """Unlike the last editor, the owner of the data is the right person whatever selected the chart."""
    facts = {
        "a": {
            "chart_id": 1,
            "indicators": [],
            "editor": {"name": "Fiona Spooner", "email": "fiona@x.org"},
            "owners": [{"name": "Fiona Spooner", "email": "fiona@x.org"}],
        }
    }
    digest.attach_mentions(facts, tag_last_editor=False)
    assert facts["a"]["owner_mentions"] == ["Fiona Spooner"]
    assert facts["a"]["editor_mention"] is None
    digest.attach_mentions(facts, tag_last_editor=True)
    # The editor is an owner, so a data-level finding does not name them a second time.
    assert facts["a"]["editor_name"] is None


def test_a_finding_with_nobody_to_name_names_nobody():
    facts = {"a": {"chart_id": 1, "indicators": [], "editor_mention": None}}
    (_, message) = _format([_result("a", "data")], facts)
    assert "last edited" not in message.text
    assert digest.ASK in message.text
    assert "Edit in admin>" in message.text


def test_an_mdim_view_gets_no_edit_link():
    """There is no single chart behind a multi-dim view, so there is nothing to edit."""
    facts = {"a": {"chart_id": None, "indicators": [], "editor_mention": None}}
    (_, message) = _format([_result("a", "chart")], facts)
    assert "Edit in admin" not in message.text
    assert "<https://ourworldindata.org/grapher/a|Chart a>" in message.text


def test_a_finding_is_laid_out_like_analytics_bites():
    """Title link and claim, the chart as an image, and the facts in one muted footer."""
    facts = {"a": {"chart_id": 1, "indicators": [], "editor_mention": None}}
    (_, message) = _format([_result("a", "chart")], facts)
    assert message.blocks is not None
    section, image, context = message.blocks
    assert "Something is off." in section["text"]["text"]
    assert image["image_url"] == "https://ourworldindata.org/grapher/a.png"
    footer = context["elements"][0]["text"]
    assert "medium" in footer and "10 views/day" in footer
    assert "View live chart" in footer and "Edit in admin" in footer
    assert footer.endswith(digest.TICK)


def test_the_digest_file_shows_the_split_the_channel_will_see():
    messages = _format([_result("a", "chart")], {})
    text = digest.render(messages)
    assert digest.MESSAGE_SEPARATOR in text and digest.THREAD_SEPARATOR in text
    assert digest.post_count(messages) == 3  # lead, finding, its evidence


def test_mentions_are_only_attached_when_the_sweep_earns_them():
    facts = {"a": {"chart_id": 1, "indicators": [], "editor": {"name": "Pablo Rosado", "email": ""}}}
    digest.attach_mentions(facts, tag_last_editor=False)
    assert facts["a"]["editor_mention"] is None
    digest.attach_mentions(facts, tag_last_editor=True)
    # No address to look up, so the plain name stands in rather than a broken mention.
    assert facts["a"]["editor_mention"] == "Pablo Rosado"


def test_a_service_account_is_never_named():
    facts = {"a": {"chart_id": 1, "indicators": [], "editor": {"name": "ETL", "email": "etl@ourworldindata.org"}}}
    digest.attach_mentions(facts, tag_last_editor=True)
    assert facts["a"]["editor_mention"] is None


def test_a_slack_outage_falls_back_to_the_plain_name(monkeypatch):
    """Slack being unreachable must not fail the run — the footer just names the person plainly."""
    from etl import config, slack_helpers

    class Unreachable:
        def users_lookupByEmail(self, email):
            raise OSError("temporary failure in name resolution")

    monkeypatch.setattr(config, "SLACK_API_TOKEN", "xoxb-not-a-real-token")
    monkeypatch.setattr(slack_helpers, "slack_client", Unreachable())
    digest._slack_member_id.cache_clear()

    facts = {"a": {"chart_id": 1, "indicators": [], "editor": {"name": "Pablo Rosado", "email": "pablo@owid.org"}}}
    digest.attach_mentions(facts, tag_last_editor=True)
    assert facts["a"]["editor_mention"] == "Pablo Rosado"
    digest._slack_member_id.cache_clear()


def test_a_reworded_repeat_of_a_posted_finding_is_not_posted_again():
    """What the model said on consecutive days about `stratospheric-ozone-concentration`, the
    second the morning after the first had been ticked. They share 7 of 23 significant words, so
    comparing claims let it through; remembering the chart does not need to compare them."""
    yesterday = _result(
        "ozone",
        "data",
        "The indicator's short description contradicts its title and the chart note by describing the metric as "
        "the 'Minimum of the daily mean ozone' rather than the average of daily minimums.",
    )
    today = _result(
        "ozone",
        "data",
        "The series and indicator are mislabeled as 'Minimum daily mean', whereas the metric is actually the "
        "average daily minimum ozone concentration over the 21 Sep – 16 Oct period.",
    )
    state = digest.stamp(digest.new_findings([yesterday], {}), {}, today=date(2026, 9, 16))
    assert digest.new_findings([today], state, today=date(2026, 9, 17)) == []


def test_a_second_problem_on_a_posted_chart_waits_for_the_cooldown():
    """One post per chart: the chart is already up for review. After the cooldown it is news again."""
    subtitle = _result("a", "chart", "The subtitle says the values are age-standardized but they are not.")
    empty = _result("a", "chart", "The chart opens with no entity selected, so a reader sees an empty chart.")
    posted_on = date(2026, 9, 1)
    state = digest.stamp(digest.new_findings([subtitle], {}), {}, today=posted_on)
    assert digest.new_findings([empty], state, today=posted_on + timedelta(days=digest.COOLDOWN_DAYS)) == []
    assert len(digest.new_findings([empty], state, today=posted_on + timedelta(days=digest.COOLDOWN_DAYS + 1))) == 1


def test_one_finding_per_chart_within_a_run_and_the_best_one_goes():
    result = _result("a", "chart", "Medium: the note is out of date.")
    result["issues"].append(result["issues"][0] | {"severity": "high", "claim": "High: the unit is wrong."})
    ((_, issue),) = digest.new_findings([result], {})
    assert issue["claim"] == "High: the unit is wrong."


def test_a_low_severity_finding_is_never_posted():
    result = _result("a", "data", "Malta's 1981 value looks implausibly high.")
    result["issues"][0]["severity"] = "low"
    assert digest.new_findings([result], {}) == []


def test_the_same_data_finding_on_a_chart_sharing_an_indicator_is_not_news():
    facts = {
        "a": {"chart_id": 1, "indicators": ["grapher/energy/energy_mix#coal_share"], "editor_mention": None},
        "b": {"chart_id": 2, "indicators": ["grapher/energy/energy_mix#coal_share"], "editor_mention": None},
    }
    claim = "The UK coal share exceeds 100% in 1913, which is impossible for a share."
    state = digest.stamp(digest.new_findings([_result("a", "data", claim)], {}, facts), {}, facts)
    reworded = "Coal share for the United Kingdom is above 100% in 1913, an impossible value for a share."
    assert digest.new_findings([_result("b", "data", reworded)], state, facts) == []
    # A chart-level finding on the second chart is about that chart, not the shared column.
    assert len(digest.new_findings([_result("b", "chart", "The subtitle is wrong.")], state, facts)) == 1


def test_a_chart_posted_over_its_data_is_not_posted_again_over_its_text():
    """What `agricultural-output-dollars` did on 2026-09-17: one post for a title that contradicts
    its indicator, one a second later for a step in the world series. Whoever opens the first is
    already looking at the chart the second is about."""
    facts = {"a": {"chart_id": 1, "indicators": ["grapher/faostat/faostat_qv#value"], "editor_mention": None}}
    result = _result("a", "data", "The world series steps up in 1992.")
    result["issues"].append(result["issues"][0] | {"kind": "chart", "claim": "The title contradicts the indicator."})
    assert len(digest.new_findings([result], {}, facts)) == 1


def test_all_old_state_formats_still_suppress_what_they_recorded():
    """The file on the runner is the only record of what the channel has seen, so the three earlier
    formats — the claim's words in the key, then a list of claims per key, then the finding's level
    in the key — are read, not dropped."""
    legacy = {
        "oil-prices-inflation-adjusted:chart:constant-indicator-metadata-price-specifie-state-subtitle-while": "2026-09-03",
        "grapher/energy/energy_mix#coal_share:data:coal-share-exceed": "2026-09-04",
        "ozone:data": [{"words": ["daily", "mean"], "date": "2026-09-10"}, {"words": ["serie"], "date": "2026-09-16"}],
        "stratospheric-ozone-concentration:chart": "2026-09-15",
    }
    assert digest._upgrade(legacy) == {
        "oil-prices-inflation-adjusted": "2026-09-03",
        "grapher/energy/energy_mix#coal_share": "2026-09-04",
        "ozone": "2026-09-16",
        "stratospheric-ozone-concentration": "2026-09-15",
    }
    state = digest._upgrade(legacy)
    assert digest.new_findings([_result("ozone", "data", "Anything at all.")], state, today=date(2026, 9, 17)) == []
    # Recorded over its data yesterday, raised over its text today: still the same chart.
    empty = _result("stratospheric-ozone-concentration", "chart", "The chart renders empty.")
    assert digest.new_findings([empty], state, today=date(2026, 9, 17)) == []


def test_stamp_records_the_day_under_every_key():
    facts = {"a": {"chart_id": 1, "indicators": ["grapher/x#y", "grapher/x#z"], "editor_mention": None}}
    state = digest.stamp(digest.new_findings([_result("a", "data")], {}, facts), {}, facts, today=date(2026, 9, 17))
    assert state == {"grapher/x#y": "2026-09-17", "grapher/x#z": "2026-09-17", "a": "2026-09-17"}


def test_a_medium_source_issue_is_held_for_the_dataset_s_next_update():
    """The owner leaves these until the dataset is updated, so posting them only asks for a reply."""
    result = _result("a", "data", "Gulf states show cereal yields several times the best in the world.")
    result["issues"][0]["origin"] = "producer"
    assert digest.new_findings([result], {}) == []


def test_a_high_source_issue_is_still_posted_and_says_where_the_fix_lies():
    result = _result("a", "data", "Belarus youth NEET jumps from 5% to 65% in one year.")
    result["issues"][0] |= {"origin": "producer", "severity": "high"}
    (_, message) = _format([result], {})
    assert "likely in the source data" in message.text


def test_a_finding_without_an_origin_is_posted_as_before():
    """Findings stored before the field existed carry no origin, and must not be held back."""
    (_, message) = _format([_result("a", "data")], {})
    assert "likely in the source data" not in message.text
