import io
import json
import urllib.error

import boto3
import pytest
from moto import mock_aws


@pytest.fixture
def ingest(monkeypatch):
    for k, v in dict(AWS_DEFAULT_REGION="ap-south-1", AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="test", BUCKET="lake", API_KEY_PARAMETER="/k").items():
        monkeypatch.setenv(k, v)
    with mock_aws():
        boto3.client("s3").create_bucket(Bucket="lake", CreateBucketConfiguration={"LocationConstraint": "ap-south-1"})
        boto3.client("ssm").put_parameter(Name="/k", Value="SECRET", Type="SecureString")
        import handler
        monkeypatch.setattr(handler, "s3", boto3.client("s3")); monkeypatch.setattr(handler, "ssm", boto3.client("ssm"))
        yield handler, monkeypatch


def fake_api(url, timeout):
    if "videoCategories" in url:
        return io.BytesIO(b'{"items": [{"id": "10", "snippet": {"title": "Music"}}]}')
    page = 2 if "pageToken=p2" in url else 1
    body = {"items": [{"id": f"video{page}{i:05d}"} for i in range(50)]}
    if page == 1:
        body["nextPageToken"] = "p2"
    return io.BytesIO(json.dumps(body).encode())


def test_reads_every_page_and_writes_one_file_per_day(ingest):
    handler, mp = ingest
    mp.setattr(handler.urllib.request, "urlopen", fake_api)
    event = {"region": "IN", "date": "2026-01-31T01:30:00Z"}
    assert handler.handler(event) == {"region": "IN", "date": "2026-01-31", "videos": 100}
    handler.handler(event)                                              # a retry overwrites, it does not duplicate
    keys = [o["Key"] for o in handler.s3.list_objects_v2(Bucket="lake")["Contents"]]
    assert keys == ["bronze/categories/region=IN/categories.json", "bronze/videos/source=api/region=IN/date=2026-01-31/videos.json"]


@pytest.mark.parametrize("code,error", [(503, "RetryableError"), (429, "RetryableError"), (403, "RuntimeError")])
def test_only_temporary_errors_are_retryable_and_the_key_never_leaks(ingest, code, error):
    handler, mp = ingest
    def fail(url, timeout): raise urllib.error.HTTPError(url, code, "x", {}, None)
    mp.setattr(handler.urllib.request, "urlopen", fail)
    with pytest.raises(Exception) as e:
        handler.handler({"region": "IN", "date": "2026-01-31"})
    assert type(e.value).__name__ == error and "SECRET" not in str(e.value)


def test_an_empty_list_is_an_error(ingest):
    handler, mp = ingest
    mp.setattr(handler.urllib.request, "urlopen", lambda url, timeout: io.BytesIO(b'{"items": []}'))
    with pytest.raises(handler.RetryableError):
        handler.handler({"region": "IN", "date": "2026-01-31"})
