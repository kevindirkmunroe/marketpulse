from unittest.mock import Mock, patch

import pytest
from botocore.exceptions import ClientError

from archival.s3_sink import S3Sink


BUCKET = "marketpulse-test"
KEY = "bronze/test.parquet"


def s3_error(status, operation):
    return ClientError(
        {
            "Error": {
                "Code": str(status),
                "Message": f"HTTP {status}",
            },
            "ResponseMetadata": {
                "HTTPStatusCode": status,
            },
        },
        operation,
    )


@pytest.fixture
def archive(tmp_path):
    path = tmp_path / "test.parquet"
    path.write_bytes(b"synthetic archival content")
    return path


@pytest.fixture
def sink():
    with patch("archival.s3_sink.boto3.client"):
        instance = S3Sink(
            bucket=BUCKET,
            region="us-west-1",
        )

    instance.client = Mock()
    return instance


@pytest.fixture
def metadata(sink, archive):
    _, checksum = sink.calculate_checksum(archive)

    return {
        "ContentLength": archive.stat().st_size,
        "ChecksumSHA256": checksum,
        "ServerSideEncryption": "AES256",
    }


def test_new_object(sink, archive, metadata):
    sink.client.head_object.side_effect = [
        s3_error(404, "HeadObject"),
        metadata,
    ]

    result = sink.upload(archive, KEY)

    assert result["status"] == "uploaded"
    assert result["resolution"] == "new_object"
    assert result["head_requests"] == 2
    assert result["put_attempts"] == 1
    assert result["attempted_upload_bytes"] == archive.stat().st_size

    assert sink.client.head_object.call_count == 2
    sink.client.put_object.assert_called_once()

    kwargs = sink.client.put_object.call_args.kwargs

    assert kwargs["IfNoneMatch"] == "*"
    assert kwargs["ChecksumSHA256"] == metadata["ChecksumSHA256"]
    assert kwargs["ServerSideEncryption"] == "AES256"


def test_identical_retry(sink, archive, metadata):
    sink.client.head_object.return_value = metadata

    result = sink.upload(archive, KEY)

    assert result["status"] == "already_exists"
    assert result["resolution"] == "preflight_match"
    assert result["head_requests"] == 1
    assert result["put_attempts"] == 0
    assert result["attempted_upload_bytes"] == 0

    sink.client.head_object.assert_called_once()
    sink.client.put_object.assert_not_called()


def test_conflicting_checksum(sink, archive, metadata):
    metadata["ChecksumSHA256"] = "different-checksum"

    sink.client.head_object.return_value = metadata

    with pytest.raises(RuntimeError, match="checksum mismatch"):
        sink.upload(archive, KEY)

    sink.client.put_object.assert_not_called()


def test_conflicting_size(sink, archive, metadata):
    metadata["ContentLength"] += 1

    sink.client.head_object.return_value = metadata

    with pytest.raises(RuntimeError, match="size mismatch"):
        sink.upload(archive, KEY)

    sink.client.put_object.assert_not_called()


def test_conflicting_encryption(sink, archive, metadata):
    metadata["ServerSideEncryption"] = "aws:kms"

    sink.client.head_object.return_value = metadata

    with pytest.raises(RuntimeError, match="encryption mismatch"):
        sink.upload(archive, KEY)

    sink.client.put_object.assert_not_called()


def test_missing_remote_checksum(sink, archive, metadata):
    del metadata["ChecksumSHA256"]

    sink.client.head_object.return_value = metadata

    with pytest.raises(RuntimeError, match="checksum mismatch"):
        sink.upload(archive, KEY)

    sink.client.put_object.assert_not_called()


def test_concurrent_creation_identical(sink, archive, metadata):
    sink.client.head_object.side_effect = [
        s3_error(404, "HeadObject"),
        metadata,
    ]

    sink.client.put_object.side_effect = s3_error(
        412, "PutObject"
    )

    result = sink.upload(archive, KEY)

    assert result["status"] == "already_exists"
    assert result["resolution"] == "conditional_write_conflict"
    assert result["head_requests"] == 2
    assert result["put_attempts"] == 1
    assert result["checksum_verified"]

    sink.client.put_object.assert_called_once()


def test_concurrent_creation_conflicting(sink, archive, metadata):
    metadata["ChecksumSHA256"] = "different-checksum"

    sink.client.head_object.side_effect = [
        s3_error(404, "HeadObject"),
        metadata,
    ]

    sink.client.put_object.side_effect = s3_error(
        412, "PutObject"
    )

    with pytest.raises(RuntimeError, match="checksum mismatch"):
        sink.upload(archive, KEY)

    sink.client.put_object.assert_called_once()


@pytest.mark.parametrize("status", [403, 500, 503])
def test_head_failure(sink, archive, status):
    sink.client.head_object.side_effect = s3_error(
        status, "HeadObject"
    )

    with pytest.raises(ClientError):
        sink.upload(archive, KEY)

    sink.client.put_object.assert_not_called()


@pytest.mark.parametrize("status", [403, 409, 500, 503])
def test_put_failure(sink, archive, status):
    sink.client.head_object.side_effect = s3_error(
        404, "HeadObject"
    )

    sink.client.put_object.side_effect = s3_error(
        status, "PutObject"
    )

    with pytest.raises(ClientError):
        sink.upload(archive, KEY)

    sink.client.put_object.assert_called_once()


def test_missing_object_after_put(sink, archive):
    sink.client.head_object.side_effect = [
        s3_error(404, "HeadObject"),
        s3_error(404, "HeadObject"),
    ]

    with pytest.raises(RuntimeError, match="missing after PUT"):
        sink.upload(archive, KEY)


def test_missing_local_file(sink, tmp_path):
    with pytest.raises(FileNotFoundError):
        sink.upload(tmp_path / "missing.parquet", KEY)

    sink.client.head_object.assert_not_called()
    sink.client.put_object.assert_not_called()


def test_empty_local_file(sink, tmp_path):
    path = tmp_path / "empty.parquet"
    path.touch()

    with pytest.raises(ValueError, match="Empty archive"):
        sink.upload(path, KEY)

    sink.client.head_object.assert_not_called()
    sink.client.put_object.assert_not_called()


