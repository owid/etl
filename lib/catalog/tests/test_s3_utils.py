import pytest
from botocore.exceptions import ClientError

from owid.catalog import s3_utils
from owid.catalog.s3_utils import UploadError, download_s3_folder, object_exists, s3_bucket_key


class MockClient:
    """Minimal stand-in for a boto3 S3 client whose head_object raises a given ClientError."""

    def __init__(self, error: ClientError | None = None):
        self.error = error
        self.calls = []

    def head_object(self, **kwargs):
        self.calls.append(kwargs)
        if self.error:
            raise self.error
        return {"ContentLength": 1}


def client_error(status: int) -> ClientError:
    return ClientError(
        {"Error": {"Code": str(status)}, "ResponseMetadata": {"HTTPStatusCode": status}},  # ty: ignore
        "HeadObject",
    )


def test_object_exists():
    client = MockClient()
    assert object_exists("s3://my-bucket/ab/cdef", client=client)  # ty: ignore
    assert client.calls == [{"Bucket": "my-bucket", "Key": "ab/cdef"}]


def test_object_exists_missing():
    assert not object_exists("s3://my-bucket/ab/cdef", client=MockClient(client_error(404)))  # ty: ignore


@pytest.mark.parametrize("status", [401, 403, 500])
def test_object_exists_raises_on_other_errors(status):
    """A failed check must not be reported as 'does not exist', or callers would re-upload blindly.

    403 in particular means our credentials are wrong, not that the object is absent.
    """
    with pytest.raises(UploadError):
        object_exists("s3://my-bucket/ab/cdef", client=MockClient(client_error(status)))  # ty: ignore


def test_s3_bucket_key():
    assert s3_bucket_key("s3://my-bucket/data/file.csv") == ("my-bucket", "data/file.csv")
    assert s3_bucket_key("https://my-bucket.s3.us-east-1.amazonaws.com/data/file.csv") == (
        "my-bucket",
        "data/file.csv",
    )


class _FolderClient:
    """A folder of files in S3, some of which fail to download."""

    def __init__(self, errors: dict[str, Exception]):
        self.errors = errors

    def download_file(self, bucket: str, key: str, filename: str) -> None:
        if key in self.errors:
            raise self.errors[key]
        with open(filename, "w") as f:
            f.write("new")


@pytest.fixture
def folder(monkeypatch):
    monkeypatch.setattr(s3_utils, "list_s3_objects", lambda *args, **kwargs: ["data/a.feather", "data/b.feather"])


def test_download_s3_folder(folder, tmp_path):
    (tmp_path / "gone.feather").write_text("old")
    download_s3_folder("s3://bucket/data/", tmp_path, client=_FolderClient({}), delete=True)  # type: ignore
    assert {f.name: f.read_text() for f in tmp_path.iterdir()} == {"a.feather": "new", "b.feather": "new"}


@pytest.mark.parametrize("error", [ClientError({"Error": {"Code": "500"}}, "GetObject"), ConnectionError("dropped")])
def test_download_s3_folder_raises_when_a_file_fails(folder, tmp_path, error):
    # The old copy stays on disk, so without an error the folder would pass for the new version.
    (tmp_path / "b.feather").write_text("old")
    (tmp_path / "gone.feather").write_text("old")
    client = _FolderClient({"data/b.feather": error})
    with pytest.raises(UploadError, match="1 of 2 files of s3://bucket/data/ failed to download: data/b.feather"):
        download_s3_folder("s3://bucket/data/", tmp_path, client=client, delete=True)  # type: ignore
    # Nothing is deleted after a failed download.
    assert (tmp_path / "gone.feather").exists()
