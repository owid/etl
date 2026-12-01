"""Tests for CSV explorer migration to new chart format.

The influenza example contains one dimension with only one choice, which gets
dropped during save unless prune_dimensions=False is set.
"""

import re
from unittest import mock

import pytest

from etl.files import yaml_dump
from etl.helpers import PathFinder
from etl.paths import STEP_DIR
from etl.viz.explorer.core import Explorer
from etl.viz.explorer.migration import migrate_csv_explorer

influenza_config = {
    "_version": 1,
    "explorerTitle": "Influenza",
    "explorerSubtitle": "Explore global data produced by the World Health Organization on influenza symptoms and cases.",
    "selection": ["Northern Hemisphere", "Southern Hemisphere"],
    "isPublished": "true",
    "thumbnail": None,
    "hideAlertBanner": "true",
    "hideAnnotationFieldsInTitle": "true",
    "yAxisMin": "0",
    "wpBlockId": "56732",
    "hasMapTab": "true",
    "pickerColumnSlugs": ["Country"],
    "downloadDataLink": None,
    "blocks": [
        {
            "type": "graphers",
            "args": [],
            "block": [
                {
                    "title": "Weekly reported cases of acute respiratory infections",
                    "subtitle": "Acute...",
                    "ySlugs": "reported_ari_cases",
                    "tableSlug": "flu_weekly",
                    "type": "LineChart DiscreteBar",
                    "Confirmed cases or Symptoms Radio": "Symptoms",
                    "Metric Dropdown": "Acute respiratory infections",
                    "Interval Radio": "Weekly",
                    "timelineMinTime": "-4043",
                },
                {
                    "title": "Monthly reported cases of acute respiratory infections",
                    "subtitle": "Acute...",
                    "ySlugs": "reported_ari_cases",
                    "tableSlug": "flu_monthly",
                    "type": "LineChart DiscreteBar",
                    "Confirmed cases or Symptoms Radio": "Symptoms",
                    "Metric Dropdown": "Acute respiratory infections",
                    "Interval Radio": "Monthly",
                    "timelineMinTime": "-4043",
                },
            ],
        },
        {
            "type": "table",
            "args": ["https://catalog.ourworldindata.org/explorers/who/latest/flu/flu.csv", "flu_weekly"],
            "block": None,
        },
        {
            "type": "columns",
            "args": ["flu_weekly"],
            "block": [
                {"slug": "country", "name": "Country", "type": "EntityName", "colorScaleNumericMinValue": "0"},
                {"slug": "date", "name": "Day", "type": "Date", "colorScaleNumericMinValue": "0"},
                {
                    "slug": "reported_ari_cases",
                    "name": "Cases of acute respiratory infections",
                    "type": "Integer",
                    "tolerance": "30",
                    "sourceName": "FluID by the World Health Organization (2023)",
                    "additionalInfo": "**Dataset Description**:\\n- FluID...release.",
                    "colorScaleNumericMinValue": "0",
                    "colorScaleScheme": "YlOrRd",
                    "unit": "reported cases",
                    "sourceLink": "https://source",
                    "dataPublishedBy": "Global...",
                },
            ],
        },
        {
            "type": "table",
            "args": ["https://catalog.ourworldindata.org/explorers/who/latest/flu/flu_monthly.csv", "flu_monthly"],
            "block": None,
        },
        {
            "type": "columns",
            "args": ["flu_monthly"],
            "block": [
                {"slug": "country", "name": "Country", "type": "EntityName", "colorScaleNumericMinValue": "0"},
                {"slug": "month_date", "name": "Month", "type": "Date", "colorScaleNumericMinValue": "0"},
                {
                    "slug": "reported_ari_cases",
                    "name": "Reported cases of acute respiratory infections",
                    "type": "Integer",
                    "tolerance": "30",
                    "sourceName": "FluID by the World Health Organization (2023)",
                    "additionalInfo": "**Dataset Description:**\\n- FluID...",
                    "colorScaleNumericMinValue": "0",
                    "colorScaleScheme": "YlOrRd",
                    "unit": "reported cases",
                    "sourceLink": "https://source",
                    "dataPublishedBy": "Global...",
                },
            ],
        },
    ],
}

expected_influenza = """
config:
  explorerTitle: Influenza
  explorerSubtitle: Explore global data produced by the World Health Organization on influenza symptoms and cases.
  selection:
    - Northern Hemisphere
    - Southern Hemisphere
  isPublished: true
  hideAlertBanner: true
  hideAnnotationFieldsInTitle: true
  yAxisMin: 0
  wpBlockId: 56732
  hasMapTab: true
  pickerColumnSlugs:
    - Country
dimensions:
  - slug: confirmed_cases_or_symptoms
    name: Confirmed cases or Symptoms
    choices:
      - slug: symptoms
        name: Symptoms
    presentation:
      type: radio
  - slug: metric
    name: Metric
    choices:
      - slug: acute_respiratory_infections
        name: Acute respiratory infections
    presentation:
      type: dropdown
  - slug: interval
    name: Interval
    choices:
      - slug: weekly
        name: Weekly
      - slug: monthly
        name: Monthly
    presentation:
      type: radio
views:
  - dimensions:
      confirmed_cases_or_symptoms: symptoms
      metric: acute_respiratory_infections
      interval: weekly
    indicators:
      y:
        - catalogPath: flu#reported_ari_cases
          display:
            name: Cases of acute respiratory infections
            type: Integer
            tolerance: 30
            sourceName: FluID by the World Health Organization (2023)
            additionalInfo: '**Dataset Description**:\\n- FluID...release.'
            colorScaleNumericMinValue: 0
            colorScaleScheme: YlOrRd
            unit: reported cases
            sourceLink: https://source
            dataPublishedBy: Global...
    config:
      title: Weekly reported cases of acute respiratory infections
      subtitle: Acute...
      type: LineChart DiscreteBar
      timelineMinTime: -4043
  - dimensions:
      confirmed_cases_or_symptoms: symptoms
      metric: acute_respiratory_infections
      interval: monthly
    indicators:
      y:
        - catalogPath: flu_monthly#reported_ari_cases
          display:
            name: Reported cases of acute respiratory infections
            type: Integer
            tolerance: 30
            sourceName: FluID by the World Health Organization (2023)
            additionalInfo: '**Dataset Description:**\\n- FluID...'
            colorScaleNumericMinValue: 0
            colorScaleScheme: YlOrRd
            unit: reported cases
            sourceLink: https://source
            dataPublishedBy: Global...
    config:
      title: Monthly reported cases of acute respiratory infections
      subtitle: Acute...
      type: LineChart DiscreteBar
      timelineMinTime: -4043
""".strip()


def test_migrate_csv_explorer():
    """Test migration from old CSV explorer config to new YAML format."""
    with mock.patch("etl.viz.explorer.migration._get_explorer_config", return_value=influenza_config):
        config = migrate_csv_explorer("influenza")
        out_yaml = yaml_dump(config)

    assert out_yaml.strip() == expected_influenza


expected_tsv_1 = """
# DO NOT EDIT THIS FILE MANUALLY. IT WAS GENERATED BY ETL step 'who/latest/influenza#influenza'.

explorerTitle	Influenza
isPublished	true
explorerSubtitle	Explore global data produced by the World Health Organization on influenza symptoms and cases.
selection	Northern Hemisphere	Southern Hemisphere
hideAlertBanner	true
hideAnnotationFieldsInTitle	true
yAxisMin	0
wpBlockId	56732
hasMapTab	true
pickerColumnSlugs	Country
graphers
	yVariableIds	Confirmed cases or Symptoms Radio	Metric Dropdown	Interval Radio	title	subtitle	type	timelineMinTime
	grapher/who/latest/flu/flu#reported_ari_cases	Symptoms	Acute respiratory infections	Weekly	Weekly reported cases of acute respiratory infections	Acute...	LineChart DiscreteBar	-4043
	grapher/who/latest/flu/flu_monthly#reported_ari_cases	Symptoms	Acute respiratory infections	Monthly	Monthly reported cases of acute respiratory infections	Acute...	LineChart DiscreteBar	-4043

columns
	catalogPath	additionalInfo	colorScaleNumericMinValue	colorScaleScheme	dataPublishedBy	name	sourceLink	sourceName	tolerance	type	unit
	grapher/who/latest/flu/flu#reported_ari_cases	**Dataset Description**:\\n- FluID...release.	0	YlOrRd	Global...	Cases of acute respiratory infections	https://source	FluID by the World Health Organization (2023)	30	Integer	reported cases
	grapher/who/latest/flu/flu_monthly#reported_ari_cases	**Dataset Description:**\\n- FluID...	0	YlOrRd	Global...	Reported cases of acute respiratory infections	https://source	FluID by the World Health Organization (2023)	30	Integer	reported cases
"""

expected_tsv_2 = """
# DO NOT EDIT THIS FILE MANUALLY. IT WAS GENERATED BY ETL step 'who/latest/influenza#influenza'.

explorerTitle	Influenza
isPublished	true
explorerSubtitle	Explore global data produced by the World Health Organization on influenza symptoms and cases.
selection	Northern Hemisphere	Southern Hemisphere
hideAlertBanner	true
hideAnnotationFieldsInTitle	true
yAxisMin	0
wpBlockId	56732
hasMapTab	true
pickerColumnSlugs	Country
graphers
	yVariableIds	Metric Dropdown	Interval Radio	title	subtitle	type	timelineMinTime
	grapher/who/latest/flu/flu#reported_ari_cases	Acute respiratory infections	Weekly	Weekly reported cases of acute respiratory infections	Acute...	LineChart DiscreteBar	-4043
	grapher/who/latest/flu/flu_monthly#reported_ari_cases	Acute respiratory infections	Monthly	Monthly reported cases of acute respiratory infections	Acute...	LineChart DiscreteBar	-4043

columns
	catalogPath	additionalInfo	colorScaleNumericMinValue	colorScaleScheme	dataPublishedBy	name	sourceLink	sourceName	tolerance	type	unit
	grapher/who/latest/flu/flu#reported_ari_cases	**Dataset Description**:\\n- FluID...release.	0	YlOrRd	Global...	Cases of acute respiratory infections	https://source	FluID by the World Health Organization (2023)	30	Integer	reported cases
	grapher/who/latest/flu/flu_monthly#reported_ari_cases	**Dataset Description:**\\n- FluID...	0	YlOrRd	Global...	Reported cases of acute respiratory infections	https://source	FluID by the World Health Organization (2023)	30	Integer	reported cases
"""


@pytest.mark.integration
def test_explorer_legacy_1(tmp_path, monkeypatch):
    """Test legacy explorer save with dimension pruning (dimensions with one choice are dropped)."""
    # Monkeypatch ExplorerLegacy.save() to return its content
    from etl.viz.explorer.legacy import ExplorerLegacy

    d = {}

    # TODO: this is ugly, fix it when we get rid of ExplorerLegacy
    def patch_save(self, *args, **kwargs):
        d["content"] = self.content

    monkeypatch.setattr(ExplorerLegacy, "save", patch_save)

    # Dump config to YAML file
    with mock.patch("etl.viz.explorer.migration._get_explorer_config", return_value=influenza_config):
        config = migrate_csv_explorer("influenza")

    # Make sure explorer can deal with int values
    config["config"]["wpBlockId"] = int(config["config"]["wpBlockId"])

    # Add topic tags required for validation
    config["topic_tags"] = ["Influenza"]

    # Create config file
    config_path = tmp_path / "influenza.config.yml"
    with open(config_path, "w") as f:
        yaml_dump(config, f)

    # The influenza explorer step is retired; its multidim step depends on the same flu dataset,
    # which the config's indicator names resolve against.
    paths = PathFinder(str(STEP_DIR / "viz/chart/who/latest/influenza"))
    assert paths._create_current_step_name() == "viz://chart/who/latest/influenza"
    paths.__dict__["dest_dir"] = tmp_path
    # `save()` exports the config to `local_config_path`, which is the real `viz/explorer/...` output
    # folder of the influenza step. On staging this test runs next to the ETL build, and a config
    # file dropped there before the step creates its dataset makes the step refuse to run.
    monkeypatch.setattr(Explorer, "local_config_path", property(lambda self: tmp_path / "influenza.config.json"))

    # Load explorer config
    config = paths.load_config(path=config_path)

    # Create explorer
    explorer = paths.create_explorer(
        config=config,
    )

    # Instead of performing the actual save, get the explorer legacy content
    explorer.save(prune_dimensions=False)

    # Now you can assert on content as needed
    content = d["content"]

    # Replace string "duplicate 12345" with "duplicate IND_ID"
    content = re.sub(r"duplicate\s+\d+", "duplicate IND_ID", content)

    assert content.strip() == expected_tsv_1.strip()


@pytest.mark.integration
def test_explorer_legacy_2(tmp_path, monkeypatch):
    """Test legacy explorer save without dimension pruning (all dimensions kept)."""
    # Monkeypatch ExplorerLegacy.save() to return its content
    from etl.viz.explorer.legacy import ExplorerLegacy

    d = {}

    # TODO: this is ugly, fix it when we get rid of ExplorerLegacy
    def patch_save(self, *args, **kwargs):
        d["content"] = self.content

    monkeypatch.setattr(ExplorerLegacy, "save", patch_save)

    # Dump config to YAML file
    with mock.patch("etl.viz.explorer.migration._get_explorer_config", return_value=influenza_config):
        config = migrate_csv_explorer("influenza")

    # Make sure explorer can deal with int values
    config["config"]["wpBlockId"] = int(config["config"]["wpBlockId"])

    # Add topic tags required for validation
    config["topic_tags"] = ["Influenza"]

    # Create config file
    config_path = tmp_path / "influenza.config.yml"
    with open(config_path, "w") as f:
        yaml_dump(config, f)

    # The influenza explorer step is retired; its multidim step depends on the same flu dataset,
    # which the config's indicator names resolve against.
    paths = PathFinder(str(STEP_DIR / "viz/chart/who/latest/influenza"))
    assert paths._create_current_step_name() == "viz://chart/who/latest/influenza"
    paths.__dict__["dest_dir"] = tmp_path
    # `save()` exports the config to `local_config_path`, which is the real `viz/explorer/...` output
    # folder of the influenza step. On staging this test runs next to the ETL build, and a config
    # file dropped there before the step creates its dataset makes the step refuse to run.
    monkeypatch.setattr(Explorer, "local_config_path", property(lambda self: tmp_path / "influenza.config.json"))

    # Load explorer config
    config = paths.load_config(path=config_path)

    # Create explorer
    explorer = paths.create_explorer(
        config=config,
    )

    # Instead of performing the actual save, get the explorer legacy content
    explorer.save()

    # Now you can assert on content as needed
    content = d["content"]

    # Replace string "duplicate 12345" with "duplicate IND_ID"
    content = re.sub(r"duplicate\s+\d+", "duplicate IND_ID", content)

    assert content.strip() == expected_tsv_2.strip()
