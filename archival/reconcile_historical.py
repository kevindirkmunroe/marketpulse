import argparse
import json
import time
from datetime import datetime, timezone
from itertools import zip_longest
from pathlib import Path

import pyarrow.parquet as pq

from archival.bronze_schema import BRONZE_SCHEMA


MISSING = object()


def parquet_records(path: Path):
    parquet = pq.ParquetFile(path)

    for batch in parquet.iter_batches(batch_size=1000):
        yield from batch.to_pylist()


def reconcile(
    source: str,
    input_path: Path,
    archive_path: Path,
) -> dict:

    started_at = time.perf_counter()

    parquet = pq.ParquetFile(archive_path)

    if not parquet.schema_arrow.equals(
        BRONZE_SCHEMA,
        check_metadata=True,
    ):
        raise ValueError("Bronze schema mismatch")

    verified_rows = 0

    with input_path.open(encoding="utf-8") as original:

        pairs = zip_longest(
            original,
            parquet_records(archive_path),
            fillvalue=MISSING,
        )

        for line_number, (line, row) in enumerate(
            pairs, 1
        ):
            if line is MISSING:
                raise ValueError(
                    f"Unexpected archive record: {line_number}"
                )

            if row is MISSING:
                raise ValueError(
                    f"Missing archive record: {line_number}"
                )

            expected = json.loads(line)

            expected_timestamp = datetime.fromisoformat(
                expected["ingested_at"]
            ).astimezone(timezone.utc)

            checks = {
                "payload": (
                    json.loads(row["payload_json"])
                    == expected["payload"]
                ),
                "ingested_at": (
                    row["ingested_at"]
                    == expected_timestamp
                ),
                "source": row["source"] == source,
                "capture_file": (
                    row["capture_file"] == input_path.name
                ),
                "capture_line": (
                    row["capture_line"] == line_number
                ),
                "schema_version": (
                    row["schema_version"] is None
                ),
                "kafka_topic": row["kafka_topic"] is None,
                "kafka_partition": (
                    row["kafka_partition"] is None
                ),
                "kafka_offset": row["kafka_offset"] is None,
                "kafka_key": row["kafka_key"] is None,
            }

            failures = [
                name
                for name, passed in checks.items()
                if not passed
            ]

            if failures:
                raise ValueError(
                    f"Record {line_number}: "
                    f"mismatched fields {failures}"
                )

            verified_rows += 1

    if verified_rows != parquet.metadata.num_rows:
        raise ValueError("Parquet metadata count mismatch")

    elapsed = time.perf_counter() - started_at

    return {
        "source": source,
        "input_path": str(input_path),
        "archive_path": str(archive_path),
        "verified_rows": verified_rows,
        "field_checks": verified_rows * 10,
        "mismatches": 0,
        "schema_preserved": True,
        "record_order_preserved": True,
        "elapsed_seconds": round(elapsed, 3),
        "rows_per_second": round(
            verified_rows / elapsed, 2
        ),
        "status": "PASS",
    }


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--source",
        required=True,
        choices=[
            "coinbase_exchange",
            "coinbase_advanced",
        ],
    )

    parser.add_argument(
        "--input",
        required=True,
        type=Path,
    )

    parser.add_argument(
        "--archive",
        required=True,
        type=Path,
    )

    args = parser.parse_args()

    result = reconcile(
        args.source,
        args.input,
        args.archive,
    )

    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
