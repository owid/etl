"""What `etl approve` compares against: production, or its copy with each chart checked on the live site."""

from types import SimpleNamespace

import pytest
import requests
from sqlalchemy.exc import OperationalError

from apps.chart_approval import cli, config_utils, target
from apps.chart_approval.target import Target, check_live_config, get_target


class FakeEnv:
    def __init__(self, name, error=None):
        self.name = name
        self.error = error
        self.engine = self

    def connect(self):
        if self.error:
            raise self.error
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def execute(self, _):
        return None


@pytest.fixture
def envs(monkeypatch):
    def use(error=None):
        monkeypatch.setattr(
            target,
            "OWIDEnv",
            SimpleNamespace(
                from_env_file=lambda _: FakeEnv("production", error),
                from_staging=lambda name: FakeEnv(f"staging-{name}"),
            ),
        )

    return use


def test_production_is_used_when_it_connects(envs):
    envs()
    t = get_target(".env.prod")
    assert (t.env.name, t.is_copy) == ("production", False)
    assert t.api is t.env


@pytest.mark.parametrize("env_file", [None, ".env.prod"])
def test_the_copy_is_used_when_production_cannot_be_read(envs, env_file):
    envs(OperationalError("SELECT 1", {}, Exception("Account is locked")))
    t = get_target(env_file)
    assert (t.env.name, t.is_copy) == ("staging-master", True)
    assert ("Account is locked" if env_file else "ENV_FILE_PROD") in (t.fallback_reason or "")
    # The data comes from production's public API, not from the copy's
    assert t.api.indicator_data_url(7) == "https://api.ourworldindata.org/v1/indicators/7.data.json"


COPY = {
    "id": 1,
    "slug": "output",
    "title": "Output",
    "version": 3,
    "isInheritanceEnabled": True,
    "forceDatapage": False,
}


@pytest.mark.parametrize(
    ("live", "published", "problem"),
    [
        ({"id": 1, "slug": "output", "title": "Output", "version": 4}, True, None),
        (
            {"id": 1, "slug": "output", "title": "Total output"},
            True,
            "edited on production since the copy was made (title)",
        ),
        ({"id": 2, "slug": "output", "title": "Output"}, True, "now serves chart 2"),
        (requests.ConnectionError("timed out"), True, "not checked against the live site: timed out"),
        ({"id": 1, "slug": "output", "title": "Output"}, False, "it isn't published there"),
    ],
)
def test_live_check(monkeypatch, live, published, problem):
    def get(url, **_):
        assert url == "https://ourworldindata.org/grapher/output.config.json"
        if isinstance(live, Exception):
            raise live
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda: live)

    monkeypatch.setattr(target, "http_session", SimpleNamespace(get=get))
    found = check_live_config(COPY, "output", published).problem
    assert found is None if problem is None else problem in (found or "")


@pytest.mark.parametrize("is_copy, unpublished, expected", [(True, None, [1]), (False, None, [1, 2]), (False, 1, [2])])
def test_a_chart_edited_or_unpublished_on_production_is_not_approved(monkeypatch, is_copy, unpublished, expected):
    """Both charts' configs are equal. Against a copy of production, the second has been edited on production since."""
    approved = []
    pd = pytest.importorskip("pandas")
    summary = pd.DataFrame({"chart_id": [1, 2], "is_approved": [False] * 2, "is_rejected": [False] * 2})

    class Loader:
        def __init__(self, *_):
            pass

        def get_diffs_summary_df(self, **_):
            return summary

        def get_diffs(self, chart_ids, **_):
            return [SimpleNamespace(chart_id=i, approve=lambda _, i=i: approved.append(i)) for i in chart_ids]

    def environment(unpublished=None):
        published = pd.DataFrame({"id": [1, 2], "published": [i != unpublished for i in (1, 2)]})
        return SimpleNamespace(engine=None, read_sql=lambda *_, **__: published)

    env = environment(unpublished)
    monkeypatch.setattr(cli, "OWID_ENV", environment())
    fake = Target(env=env, api=env, fallback_reason="locked" if is_copy else None)  # ty: ignore
    monkeypatch.setattr(cli, "get_target", lambda _: fake)
    monkeypatch.setattr(cli, "ChartDiffsLoader", Loader)
    monkeypatch.setattr(cli, "get_chart_config_with_hashes", lambda *_, **__: {"title": "Output"})
    monkeypatch.setattr(cli, "get_chart_config", lambda chart_id, _: {"slug": f"chart-{chart_id}"})
    monkeypatch.setattr(cli, "is_published", lambda *_: True)
    monkeypatch.setattr(
        cli, "check_live_config", lambda _, slug, __: cli.LiveCheck(None, "edited" if slug == "chart-2" else None)
    )
    result = cli.approve_identical_chart_diffs(dry_run=False)
    assert approved == expected
    assert result == (len(approved), 2)


def test_resolve_defaults_compares_what_the_reader_sees(monkeypatch):
    """The upgraded chart lacks the fields equal to a default, which production's still has."""
    schema = {
        "properties": {
            "hasMapTab": {"default": False},
            "yAxis": {"$ref": "#/$defs/axis"},
            "dimensions": {
                "items": {"properties": {"display": {"properties": {"tolerance": {"default": 0}, "color": {}}}}}
            },
        },
        "$defs": {"axis": {"properties": {"max": {"default": "auto"}}}},
    }
    metadata = {"unit": "tonnes", "shortUnit": "t", "display": {"tolerance": 5}, "descriptionShort": "Total output."}
    monkeypatch.setattr(config_utils, "_schema", lambda _: schema)
    monkeypatch.setattr(config_utils, "get_indicator_metadata", lambda _: metadata)
    api = SimpleNamespace(indicator_metadata_url=lambda i: str(i))

    def resolved(display, **config):
        dimensions = [{"property": "y", "variableId": 1, "display": display}]
        return config_utils.resolve_defaults({"$schema": "013", "dimensions": dimensions} | config, api)  # ty: ignore

    upgraded = resolved({})
    assert upgraded == resolved(
        {"tolerance": 5, "unit": "tonnes"}, hasMapTab=False, yAxis={"max": "auto"}, subtitle="Total output."
    )
    # The indicator sets 5, so a chart that sets 0 differs although 0 is the schema's default
    assert upgraded != resolved({"tolerance": 0})
    assert upgraded != resolved({}, hasMapTab=True)
    assert upgraded != resolved({}, subtitle="Output.")


def test_entity_notes_compare_across_the_old_and_the_new_field():
    """The newer field only adds a capital letter and a period to the same note."""
    old = config_utils._entity_notes("Atlantis: lost city\nBorduria: a country", None)
    new = config_utils._entity_notes(
        None, [{"entities": ["Atlantis"], "text": "Lost city."}, {"entities": ["Borduria"], "text": "A country."}]
    )
    assert old == new == {"Atlantis": "Lost city", "Borduria": "A country"}
    assert config_utils._entity_notes(None, [{"entities": ["Atlantis"], "text": "Sunken city."}]) != {
        "Atlantis": "Lost city"
    }


def test_the_approval_comparison_resolves_defaults(monkeypatch):
    """The config that is compared: defaults resolved with the indicator's own API, and ids replaced by the data."""
    monkeypatch.setattr(config_utils, "_schema", lambda _: {"properties": {"hasMapTab": {"default": False}}})
    monkeypatch.setattr(config_utils, "get_indicator_metadata", lambda url: {"unit": url})
    monkeypatch.setattr(config_utils, "get_variable_data_hash", lambda i, api, round_values: f"data of {api.name}")
    config = {"$schema": "013", "version": 2, "hasMapTab": False, "dimensions": [{"property": "y", "variableId": 1}]}
    monkeypatch.setattr(config_utils, "get_chart_config", lambda *_: config)
    env = SimpleNamespace(engine=None)
    api = SimpleNamespace(name="public", indicator_metadata_url=lambda i: f"tonnes {i}")
    assert config_utils.get_chart_config_with_hashes(1, env, api=api) == {  # ty: ignore
        "$schema": "013",
        "dimensions": [{"property": "y", "variableId": "data of public", "display": {"unit": "tonnes 1"}}],
    }
