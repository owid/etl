from owl.dataset import DatasetMeta, _dataset_meta_from_dict, _datasetmeta_to_dict


def test_owners_reach_the_catalog_metadata():
    # Grapher refuses a dataset without owners, so Owl's own metadata must carry them through.
    meta = _dataset_meta_from_dict(_datasetmeta_to_dict(DatasetMeta(title="T", owners=["Ana", "Bo"])))
    assert meta.owners == ["Ana", "Bo"]
    assert _dataset_meta_from_dict({"dataset": {"title": "T"}}).owners == []
