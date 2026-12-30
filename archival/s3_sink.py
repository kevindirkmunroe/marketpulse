import base64
import hashlib
import time
from pathlib import Path

import boto3
from botocore.exceptions import ClientError


class S3Sink:

    def __init__(self, bucket: str, region: str):
        self.bucket = bucket
        self.region = region

        self.client = boto3.client(
            "s3",
            region_name=region,
        )

    @staticmethod
    def calculate_checksum(path: Path) -> tuple[str, str]:
        digest = hashlib.sha256()

        with path.open("rb") as file:
            while chunk := file.read(1024 * 1024):
                digest.update(chunk)

        return (
            digest.hexdigest(),
            base64.b64encode(digest.digest()).decode("ascii"),
        )

    def upload(self, path: Path, key: str) -> dict:
        path = Path(path)

        if not path.is_file():
            raise FileNotFoundError(path)

        size = path.stat().st_size

        if size == 0:
            raise ValueError("Cannot upload an empty archive")

        checksum_hex, checksum_base64 = (
            self.calculate_checksum(path)
        )

        started = time.perf_counter()
        status = "uploaded"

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

        except ClientError as error:
            status_code = error.response.get(
                "ResponseMetadata", {}
            ).get("HTTPStatusCode")

            if status_code != 412:
                raise

            status = "already_exists"

        metadata = self.client.head_object(
            Bucket=self.bucket,
            Key=key,
            ChecksumMode="ENABLED",
        )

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

        elapsed = time.perf_counter() - started

        return {
            "bucket": self.bucket,
            "key": key,
            "status": status,
            "size_bytes": size,
            "sha256_hex": checksum_hex,
            "sha256_base64": checksum_base64,
            "checksum_verified": True,
            "size_verified": True,
            "encryption_verified": True,
            "elapsed_seconds": round(elapsed, 3),
        }
