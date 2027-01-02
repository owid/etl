"""Tests for syncing catalog datasets to the public and private buckets."""

import hashlib

import pytest

from etl.publish import sync_folder

DATASET = "garden/ns/2024-01-01/ds"


class FakeS3:
    """In-memory stand-in for the few boto3 calls sync_folder makes."""

    def __init__(self):
        self.buckets: dict[str, dict[str, bytes]] = {"public": {}, "private": {}}

    def upload_file(self, filename, bucket, key, ExtraArgs=None):
        with open(filename, "rb") as f:
            self.buckets[bucket][key] = f.read()

    def delete_object(self, Bucket, Key):
        del self.buckets[Bucket][Key]

    def list_objects(self, Bucket, Prefix, **kwargs):
        contents = [
            {"Key": k, "ETag": f'"{hashlib.md5(v).hexdigest()}"'}
            for k, v in self.buckets[Bucket].items()
            if k.startswith(Prefix)
        ]
        return {"IsTruncated": False, "Contents": contents}

    def names(self, bucket):
        return {k.rsplit("/", 1)[1] for k in self.buckets[bucket]}


@pytest.fixture
def catalog(tmp_path):
    folder = tmp_path / DATASET
    folder.mkdir(parents=True)
    for name in ["index.json", "tb.meta.json", "tb.feather", "tb.parquet"]:
        (folder / name).write_text(name)
    return tmp_path


def sync(s3, catalog, public):
    sync_folder(s3, "public", catalog, catalog / DATASET, DATASET, public=public, private_bucket="private")


def test_making_a_dataset_private_deletes_its_public_data_files(catalog):
    s3 = FakeS3()
    sync(s3, catalog, public=True)
    assert s3.names("public") == {"index.json", "tb.meta.json", "tb.feather", "tb.parquet"}

    sync(s3, catalog, public=False)

    # Metadata stays public for discoverability; the data is only in the private bucket.
    assert s3.names("public") == {"index.json", "tb.meta.json"}
    assert s3.names("private") == {"tb.meta.json", "tb.feather", "tb.parquet"}


def test_syncing_an_unchanged_private_dataset_keeps_its_files(catalog):
    s3 = FakeS3()
    sync(s3, catalog, public=False)
    before = {bucket: dict(objects) for bucket, objects in s3.buckets.items()}

    sync(s3, catalog, public=False)

    assert s3.buckets == before


def test_failed_delete_is_raised(catalog, monkeypatch):
    s3 = FakeS3()
    sync(s3, catalog, public=True)

    def fail(**kwargs):
        raise RuntimeError("no permission")

    monkeypatch.setattr(s3, "delete_object", fail)
    with pytest.raises(RuntimeError, match="no permission"):
        sync(s3, catalog, public=False)
