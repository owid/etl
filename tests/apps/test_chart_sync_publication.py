"""Chart-sync changes publication state with PATCH, never with the config save."""

from unittest import mock

import pytest

from apps.chart_sync import admin_api
from apps.chart_sync.admin_api import AdminAPI, AdminAPIError
from apps.chart_sync.cli import _config_for_save, _sync_publication


def test_save_keeps_the_target_state_when_publishing():
    # The source is published and the target is a draft: the save must not publish it,
    # since the server stops honouring the key in a config body.
    config = {"title": "T", "isPublished": True}
    assert _config_for_save(config, target_published=False) == {"title": "T", "isPublished": False}
    assert config["isPublished"] is True, "the source config is left alone"


def test_save_keeps_the_target_state_when_unpublishing():
    # A missing key reads as an unpublish on the server, so the key must stay, set to the target's state.
    assert _config_for_save({"isPublished": False}, target_published=True) == {"isPublished": True}


def test_save_adds_no_key_once_configs_stop_carrying_it():
    assert _config_for_save({"title": "T"}, target_published=True) == {"title": "T"}


def test_save_adds_the_key_when_the_target_still_reads_it():
    # A source without the key (its grapher dropped it), synced to a target admin that still reads it:
    # leaving the key out would unpublish the target.
    body = _config_for_save({"title": "T"}, target_published=True, target_config={"isPublished": True})
    assert body == {"title": "T", "isPublished": True}


def test_save_sends_no_key_when_neither_side_has_it():
    body = _config_for_save({"title": "T"}, target_published=True, target_config={"title": "T"})
    assert body == {"title": "T"}


def test_save_drops_the_key_when_the_target_no_longer_has_it():
    # A target admin that ignores the key would store it as a stray field.
    source = {"title": "T", "isPublished": True}
    body = _config_for_save(source, target_published=True, target_config={"title": "T"})
    assert body == {"title": "T"}
    assert source["isPublished"] is True, "the source config is left alone"


@pytest.mark.parametrize(
    "source, target, expected",
    [(True, False, [True]), (False, True, [False]), (True, True, []), (False, False, [])],
)
def test_sync_publication_patches_only_on_a_difference(source, target, expected):
    api = mock.Mock(spec=AdminAPI)
    _sync_publication(api, 7, source, target, user_id=3)
    assert [c.kwargs["published"] for c in api.patch_chart.call_args_list] == expected
    for call in api.patch_chart.call_args_list:
        assert call.args == (7,) and call.kwargs["user_id"] == 3


def _api():
    return AdminAPI(mock.Mock(admin_api="https://admin.example/api"), api_key="k")


def test_patch_chart_sends_only_what_it_was_given():
    resp = mock.Mock(status_code=200)
    resp.json.return_value = {"success": True}
    with mock.patch.object(admin_api.http_session, "patch", return_value=resp) as patch:
        _api().patch_chart(5, published=True, user_id=2)
    assert patch.call_args.args == ("https://admin.example/api/charts/5",)
    assert patch.call_args.kwargs["json"] == {"published": True}
    assert patch.call_args.kwargs["headers"]["x-act-as-user"] == "2"


def test_patch_chart_needs_something_to_change():
    with pytest.raises(ValueError):
        _api().patch_chart(5)


@pytest.mark.parametrize(
    "call",
    [
        lambda api: api.put_grapher_config(1, {"title": "T", "isPublished": True}),
        lambda api: api.upsert_chart_etl_config("uuid", {"title": "T", "isPublished": True}),
    ],
)
def test_etl_config_layers_reject_publication_state(call):
    with mock.patch.object(admin_api, "requests_with_retry") as retry:
        with pytest.raises(AdminAPIError, match="isPublished"):
            call(_api())
    retry.assert_not_called()
