import os
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from archival.bronze_schema import BRONZE_SCHEMA


class BronzeParquetWriter:

    def __init__(
        self,
        output_path: Path,
        max_batch_rows: int = 1000,
        max_batch_bytes: int = 16 * 1024 * 1024,
        compression: str = "snappy",
    ):
        if max_batch_rows <= 0 or max_batch_bytes <= 0:
            raise ValueError("Batch limits must be positive")

        self.output_path = Path(output_path)
        self.max_batch_rows = max_batch_rows
        self.max_batch_bytes = max_batch_bytes
        self.compression = compression

        self.batch = []
        self.batch_bytes = 0

        self.total_rows = 0
        self.total_batches = 0
        self.max_observed_batch_rows = 0
        self.max_observed_batch_bytes = 0

        self.writer = None
        self.temp_path = None
        self.closed = False

    def __enter__(self):
        self.output_path.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        if self.output_path.exists():
            raise FileExistsError(self.output_path)

        fd, path = tempfile.mkstemp(
            prefix=f".{self.output_path.name}.",
            suffix=".tmp",
            dir=self.output_path.parent,
        )

        os.close(fd)
        self.temp_path = Path(path)

        try:
            self.writer = pq.ParquetWriter(
                self.temp_path,
                BRONZE_SCHEMA,
                compression=self.compression,
            )
        except BaseException:
            self.temp_path.unlink(missing_ok=True)
            raise

        return self

    def write(self, record: dict):
        if self.closed or self.writer is None:
            raise RuntimeError("Writer is not open")

        record_bytes = len(
            record["payload_json"].encode("utf-8")
        )

        if self.batch and (
            len(self.batch) >= self.max_batch_rows
            or self.batch_bytes + record_bytes
            > self.max_batch_bytes
        ):
            self.flush()

        self.batch.append(record)
        self.batch_bytes += record_bytes

        if (
            len(self.batch) >= self.max_batch_rows
            or self.batch_bytes >= self.max_batch_bytes
        ):
            self.flush()

    def flush(self):
        if not self.batch:
            return

        table = pa.Table.from_pylist(
            self.batch,
            schema=BRONZE_SCHEMA,
        )

        table.validate(full=True)

        self.writer.write_table(table)

        self.total_rows += table.num_rows
        self.total_batches += 1

        self.max_observed_batch_rows = max(
            self.max_observed_batch_rows,
            table.num_rows,
        )

        self.max_observed_batch_bytes = max(
            self.max_observed_batch_bytes,
            self.batch_bytes,
        )

        self.batch.clear()
        self.batch_bytes = 0

    def __exit__(self, exc_type, exc_value, traceback):
        try:
            if exc_type is None:
                self.flush()

            self.writer.close()

            if exc_type is None:
                if self.total_rows == 0:
                    raise ValueError(
                        "Cannot publish an empty archive"
                    )

                os.link(
                    self.temp_path,
                    self.output_path,
                )

        finally:
            self.closed = True

            try:
                if not self.writer.is_open:
                    pass
                else:
                    self.writer.close()
            finally:
                self.temp_path.unlink(missing_ok=True)

        return False

    def summary(self):
        return {
            "output_path": str(self.output_path),
            "compression": self.compression,
            "total_rows": self.total_rows,
            "total_batches": self.total_batches,
            "max_observed_batch_rows":
                self.max_observed_batch_rows,
            "max_observed_batch_bytes":
                self.max_observed_batch_bytes,
            "output_bytes": (
                self.output_path.stat().st_size
                if self.output_path.exists()
                else 0
            ),
        }
