import json
from datetime import datetime, timezone


VALID_SOURCES = {
    "coinbase_exchange",
    "coinbase_advanced",
}


def historical_record(
    record: dict,
    source: str,
    capture_file: str,
    capture_line: int,
) -> dict:

    if source not in VALID_SOURCES:
        raise ValueError(f"Unsupported source: {source}")

    if not isinstance(record, dict):
        raise ValueError("Record must be a JSON object")

    payload = record["payload"]

    if not isinstance(payload, dict):
        raise ValueError("Payload must be a JSON object")

    ingested_at = datetime.fromisoformat(
        record["ingested_at"]
    )

    if ingested_at.tzinfo is None:
        raise ValueError(
            "Ingestion timestamp must include timezone"
        )

    return {
        "schema_version": None,
        "source": source,
        "ingested_at": ingested_at.astimezone(timezone.utc),
        "payload_json": json.dumps(
            payload,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ),
        "kafka_topic": None,
        "kafka_partition": None,
        "kafka_offset": None,
        "kafka_key": None,
        "capture_file": capture_file,
        "capture_line": capture_line,
    }

def kafka_record(message) -> dict:
    if message.error() is not None:
        raise ValueError(
            f"Cannot archive Kafka error: {message.error()}"
        )

    if message.value() is None:
        raise ValueError("Kafka message has no value")

    envelope = json.loads(message.value())

    if not isinstance(envelope, dict):
        raise ValueError("Kafka envelope must be an object")

    schema_version = envelope.get("schema_version")

    if type(schema_version) is not int or schema_version != 1:
        raise ValueError(
            f"Unsupported schema version: {schema_version}"
        )

    source = envelope.get("source")

    if source not in VALID_SOURCES:
        raise ValueError(f"Unsupported source: {source}")

    payload = envelope.get("payload")

    if not isinstance(payload, dict):
        raise ValueError("Payload must be an object")

    timestamp = envelope.get("ingested_at")

    if not isinstance(timestamp, str):
        raise ValueError("Missing ingestion timestamp")

    ingested_at = datetime.fromisoformat(timestamp)

    if ingested_at.tzinfo is None:
        raise ValueError(
            "Ingestion timestamp must include timezone"
        )

    ingested_at = ingested_at.astimezone(timezone.utc)

    topic = message.topic()
    partition = message.partition()
    offset = message.offset()
    key = message.key()

    if not isinstance(topic, str) or not topic:
        raise ValueError("Invalid Kafka topic")

    if type(partition) is not int or partition < 0:
        raise ValueError("Invalid Kafka partition")

    if type(offset) is not int or offset < 0:
        raise ValueError("Invalid Kafka offset")

    if key is not None and not isinstance(key, bytes):
        raise ValueError("Invalid Kafka key")

    return {
        "schema_version": schema_version,
        "source": source,
        "ingested_at": ingested_at,
        "payload_json": json.dumps(
            payload,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ),
        "kafka_topic": topic,
        "kafka_partition": partition,
        "kafka_offset": offset,
        "kafka_key": key,
        "capture_file": None,
        "capture_line": None,
    }