import argparse
import json
import os
from pathlib import Path

from archival.s3_sink import S3Sink


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--root",
        type=Path,
        default=Path("data/parquet/bronze"),
    )

    parser.add_argument(
        "--bucket",
        default=os.getenv("MARKETPULSE_S3_BUCKET"),
    )

    parser.add_argument(
        "--region",
        default=os.getenv(
            "MARKETPULSE_AWS_REGION",
            "us-west-1",
        ),
    )

    args = parser.parse_args()

    if not args.bucket:
        parser.error("S3 bucket must be specified")

    files = sorted(args.root.rglob("*.parquet"))

    if not files:
        raise RuntimeError("No Parquet archives found")

    sink = S3Sink(
        bucket=args.bucket,
        region=args.region,
    )

    results = []

    for path in files:
        key = (
            "bronze/"
            + path.relative_to(args.root).as_posix()
        )

        result = sink.upload(path, key)

        results.append(result)

        print(json.dumps(result, indent=2))

    summary = {
        "total_objects": len(results),
        "uploaded": sum(
            r["status"] == "uploaded" for r in results
        ),
        "already_exists": sum(
            r["status"] == "already_exists"
            for r in results
        ),
        "total_bytes": sum(
            r["size_bytes"] for r in results
        ),
        "all_checksums_verified": all(
            r["checksum_verified"] for r in results
        ),
    }

    print("\nUpload summary:")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
