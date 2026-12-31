import pyarrow as pa


BRONZE_SCHEMA = pa.schema(
    [
        pa.field("schema_version", pa.int32(), nullable=True),
        pa.field("source", pa.string(), nullable=False),
        pa.field(
            "ingested_at",
            pa.timestamp("us", tz="UTC"),
            nullable=False,
        ),
        pa.field("payload_json", pa.large_string(), nullable=False),
        pa.field("kafka_topic", pa.string(), nullable=True),
        pa.field("kafka_partition", pa.int32(), nullable=True),
        pa.field("kafka_offset", pa.int64(), nullable=True),
        pa.field("kafka_key", pa.binary(), nullable=True),
        pa.field("capture_file", pa.string(), nullable=True),
        pa.field("capture_line", pa.int64(), nullable=True),
    ],
    metadata={
        b"marketpulse.layer": b"bronze",
        b"marketpulse.storage_schema_version": b"1",
    },
)
