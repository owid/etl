from unittest.mock import MagicMock

from owid.catalog import Annotation, DatasetMeta, VariableMeta

from etl.grapher import model as gm


def test_source_description():
    """Make sure description as a TypedDict works correctly"""
    description: gm.SourceDescription = {"link": "ABC"}
    d = {"description": description}
    s = gm.Source(**d)  # ty: ignore
    assert "link" in s.description
    assert s.description["link"] == "ABC"


def test_remap_variable_ids():
    config = {
        "dimensions": [
            {
                "variableId": 988133,
                "color": "#3182bd",
            }
        ],
        "sortColumnSlug": "988133",
        "columnSlug": "988133",
        "unknownStrColumnSlug": "988133",
        "unknownIntColumnSlug": 988133,
    }

    remap_ids = {988133: 123456}

    new_config = gm._remap_variable_ids(config, remap_ids)

    assert new_config["dimensions"][0]["variableId"] == 123456
    assert new_config["sortColumnSlug"] == "123456"
    assert new_config["columnSlug"] == "123456"
    assert new_config["unknownStrColumnSlug"] == "123456"
    assert new_config["unknownIntColumnSlug"] == 123456


def test_extract_variable_ids_from_config():
    config = {
        "dimensions": [
            {"variableId": 988133, "property": "y"},
            {"variableId": "988134", "property": "x"},
        ],
        "sortColumnSlug": "988135",
        "map": {"columnSlug": "988136"},
        "minTime": 1950,
    }

    assert gm._extract_variable_ids_from_config(config) == {988133, 988134, 988135, 988136}


def test_chart_config_includes_chart_level_flags():
    class ChartConfigStub:
        config = {"slug": "test-chart"}

    class ChartStub:
        chart_config = ChartConfigStub()
        isInheritanceEnabled = 1
        forceDatapage = 1

    config = gm.Chart.config.fget(ChartStub())

    assert config["slug"] == "test-chart"
    assert config["isInheritanceEnabled"] is True
    assert config["forceDatapage"] is True


def test_chart_load_patch_config_reads_the_authored_layer():
    """`load_patch_config` must read `charts.patchConfigId`, not `configId`.

    The two are different rows: `configId`'s is the merged config that renders, `patchConfigId`'s
    is what someone authored in the chart editor. Reading the wrong one would make every chart
    look edited by hand.
    """
    from sqlalchemy import select

    from etl.grapher.model import Chart, ChartConfig

    class SessionStub:
        def __init__(self):
            self.statement = None

        def scalar(self, statement):
            self.statement = statement
            return {"slug": "whales-caught", "note": "Authored in the admin."}

    class ChartStub:
        id = 7118

    session = SessionStub()
    patch = Chart.load_patch_config(ChartStub(), session)  # ty: ignore[invalid-argument-type]

    assert patch == {"slug": "whales-caught", "note": "Authored in the admin."}
    compiled = str(session.statement)
    assert "patchConfigId" in compiled, compiled
    assert '"configId"' not in compiled, compiled
    expected = str(
        select(ChartConfig.config).join(Chart, ChartConfig.id == Chart.patchConfigId).where(Chart.id == 7118)
    )
    assert compiled == expected


def test_variable_from_metadata_writes_annotations_in_camel_case():
    meta = VariableMeta(unit="", annotations=[Annotation(text="Note.", entities=["France"], time=2003, time_end=2017)])
    variable = gm.Variable.from_variable_metadata(
        meta,
        short_name="a",
        timespan="",
        dataset_id=1,
        source_id=None,
        catalog_path="grapher/a/2020/a/a#a",
        dimensions=None,
    )
    assert variable.annotations == [{"text": "Note.", "entities": ["France"], "time": 2003, "timeEnd": 2017}]


def test_repushing_a_dataset_credits_the_edit_but_keeps_its_creator():
    meta = DatasetMeta(short_name="energy", version="2026-01-01", title="Energy")
    existing = gm.Dataset.from_dataset_metadata(meta, namespace="energy", user_id=47, table_names=["energy"])
    pushed = gm.Dataset.from_dataset_metadata(meta, namespace="energy", user_id=62, table_names=["energy"])

    ds = pushed.upsert(MagicMock(**{"scalar.return_value": existing}))

    assert ds is existing
    assert (ds.createdByUserId, ds.dataEditedByUserId, ds.metadataEditedByUserId) == (47, 62, 62)


def test_origin_upsert_saves_a_new_origin_when_only_its_license_changes():
    from owid.catalog import License, Origin
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    engine = create_engine("sqlite://")
    gm.Origin.__table__.create(engine)  # ty: ignore

    def upsert(license):
        return gm.Origin.from_origin(Origin(producer="P", title="T", license=license)).upsert(session)

    with Session(engine) as session:
        saved = upsert(License(name="CC BY 4.0"))
        session.flush()
        # Compare against licenses read back from the database, not the objects in the session.
        session.expire_all()

        assert upsert(License(name="CC BY 4.0")).id == saved.id
        fixed = upsert(License(name="CC BY 4.0", url="https://p.org/terms"))
        session.flush()
        session.expire_all()
        assert fixed.id != saved.id
        assert fixed.license == {"name": "CC BY 4.0", "url": "https://p.org/terms"}
