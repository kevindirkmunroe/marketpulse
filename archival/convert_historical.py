import argparse
import json
import time
from pathlib import Path

from archival.bronze_record import (
    VALID_SOURCES,
    historical_record,
)
from archival.parquet_writer import BronzeParquetWriter


def convert(
    source: str,
    input_path: Path,
    output_root: Path,
    compression: str = "snappy",
) -> dict:

    started_at = time.perf_counter()
    input_bytes = input_path.stat().st_size

    with input_path.open(encoding="utf-8") as f:
        first_line = f.readline()

        if not first_line:
            raise ValueError("Input capture is empty")

        first_record = historical_record(
            json.loads(first_line),
            source,
            input_path.name,
            1,
        )

        capture_date = (
            first_record["ingested_at"]
            .date()
            .isoformat()
        )

        output_path = (
            output_root
            / f"source={source}"
            / f"date={capture_date}"
            / f"{input_path.stem}.parquet"
        )

        f.seek(0)

        with BronzeParquetWriter(
            output_path,
            compression=compression,
        ) as writer:

            for line_number, line in enumerate(f, 1):
                try:
                    row = historical_record(
                        json.loads(line),
                        source,
                        input_path.name,
                        line_number,
                    )

                    if (
                        row["ingested_at"].date().isoformat()
                        != capture_date
                    ):
                        raise ValueError(
                            "Capture crosses UTC date boundary"
                        )

                    writer.write(row)

                except Exception as exc:
                    raise ValueError(
                        f"{input_path.name}, "
                        f"line {line_number}: {exc}"
                    ) from exc

    elapsed = time.perf_counter() - started_at

    summary = writer.summary()
    output_bytes = summary["output_bytes"]

    summary.update({
        "source": source,
        "input_path": str(input_path),
        "input_bytes": input_bytes,
        "elapsed_seconds": round(elapsed, 3),
        "rows_per_second": round(
            writer.total_rows / elapsed, 2
        ),
        "compression_ratio": round(
            input_bytes / output_bytes, 4
        ),
        "storage_reduction_pct": round(
            (1 - output_bytes / input_bytes) * 100,
            4,
        ),
    })

    return summary


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--source",
        required=True,
        choices=sorted(VALID_SOURCES),
    )

    parser.add_argument(
        "--path",
        required=True,
        type=Path,
    )

    parser.add_argument(
        "--output-root",
        type=Path,
        default=Path("data/parquet/bronze"),
    )

    parser.add_argument(
        "--compression",
        default="snappy",
        choices=["snappy", "zstd", "gzip", "none"],
    )

    args = parser.parse_args()

    summary = convert(
        args.source,
        args.path,
        args.output_root,
        args.compression,
    )

    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
