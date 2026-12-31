import base64
import hashlib
import time
from pathlib import Path

import boto3
from botocore.exceptions import ClientError


class S3Sink:

    def __init__(self, bucket: str, region: str):
        self.bucket = bucket
        self.client = boto3.client(
            "s3",
            region_name=region,
        )

    @staticmethod
    def calculate_checksum(path: Path):
        digest = hashlib.sha256()

        with path.open("rb") as file:
            while chunk := file.read(1024 * 1024):
                digest.update(chunk)

        return (
            digest.hexdigest(),
            base64.b64encode(
                digest.digest()
            ).decode("ascii"),
        )

    def _head_object(self, key: str):
        try:
            return self.client.head_object(
                Bucket=self.bucket,
                Key=key,
                ChecksumMode="ENABLED",
            )

        except ClientError as error:
            status_code = error.response[
                "ResponseMetadata"
            ]["HTTPStatusCode"]

            if status_code == 404:
                return None

            raise

    @staticmethod
    def _verify_object(
        metadata: dict,
        key: str,
        size: int,
        checksum_base64: str,
    ):
        if metadata["ContentLength"] != size:
            raise RuntimeError(
                f"S3 object size mismatch: {key}"
            )

        if metadata.get("ChecksumSHA256") != checksum_base64:
            raise RuntimeError(
                f"S3 object checksum mismatch: {key}"
            )

        if metadata.get("ServerSideEncryption") != "AES256":
            raise RuntimeError(
                f"S3 object encryption mismatch: {key}"
            )

    def upload(self, path: Path, key: str):
        path = Path(path)

        if not path.is_file():
            raise FileNotFoundError(path)

        size = path.stat().st_size

        if size == 0:
            raise ValueError(f"Empty archive: {path}")

        checksum_hex, checksum_base64 = (
            self.calculate_checksum(path)
        )

        started = time.perf_counter()

        head_requests = 1
        put_attempts = 0
        attempted_upload_bytes = 0

        metadata = self._head_object(key)

        if metadata is not None:
            status = "already_exists"
            resolution = "preflight_match"

        else:
            put_attempts += 1
            attempted_upload_bytes += size

            try:
                with path.open("rb") as file:
                    self.client.put_object(
                        Bucket=self.bucket,
                        Key=key,
                        Body=file,
                        ContentLength=size,
                        ContentType="application/vnd.apache.parquet",
                        ServerSideEncryption="AES256",
                        ChecksumSHA256=checksum_base64,
                        IfNoneMatch="*",
                    )

                status = "uploaded"
                resolution = "new_object"

            except ClientError as error:
                status_code = error.response[
                    "ResponseMetadata"
                ]["HTTPStatusCode"]

                if status_code != 412:
                    raise

                status = "already_exists"
                resolution = "conditional_write_conflict"

            head_requests += 1
            metadata = self._head_object(key)

            if metadata is None:
                raise RuntimeError(
                    f"S3 object missing after PUT: {key}"
                )

        self._verify_object(
            metadata,
            key,
            size,
            checksum_base64,
        )

        return {
            "bucket": self.bucket,
            "key": key,
            "status": status,
            "resolution": resolution,
            "size_bytes": size,
            "sha256_hex": checksum_hex,
            "sha256_base64": checksum_base64,
            "checksum_verified": True,
            "size_verified": True,
            "encryption_verified": True,
            "head_requests": head_requests,
            "put_attempts": put_attempts,
            "attempted_upload_bytes": attempted_upload_bytes,
            "elapsed_seconds": round(
                time.perf_counter() - started,
                3,
            ),
        }