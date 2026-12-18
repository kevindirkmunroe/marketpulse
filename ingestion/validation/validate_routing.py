import argparse
import json
import time

from collections import Counter
from pathlib import Path

from ingestion.producers.message_router import (
    MessageRouter,
    EXCHANGE_SOURCE,
    ADVANCED_SOURCE,
    TRADES_TOPIC,
    ORDERBOOK_TOPIC,
    DLQ_TOPIC
)

from ingestion.profiling.partitioning import get_partition


def validate_capture(capture_file: Path, source: str):

    router = MessageRouter()

    topic_counts = Counter()
    partition_counts = Counter()
    routing_errors = Counter()
    product_counts = Counter()

    total_messages = 0
    payload_mismatches = 0
    timestamp_mismatches = 0
    source_mismatches = 0

    started_at = time.perf_counter()

    with capture_file.open(encoding="utf-8") as f:

        for line in f:

            record = json.loads(line)

            event = record["payload"]
            ingested_at = record["ingested_at"]

            routed = router.route(
                source=source,
                event=event,
                ingested_at=ingested_at
            )

            total_messages += 1
            topic_counts[routed.topic] += 1

            if routed.payload["payload"] != event:
                payload_mismatches += 1

            if routed.payload["ingested_at"] != ingested_at:
                timestamp_mismatches += 1

            if routed.payload["source"] != source:
                source_mismatches += 1

            if routed.topic == DLQ_TOPIC:

                reason = routed.payload["routing_error"]
                routing_errors[reason] += 1

            if routed.topic in (
                TRADES_TOPIC,
                ORDERBOOK_TOPIC
            ):

                product_counts[routed.key] += 1

                partition = get_partition(
                    routed.key, 6
                )

                partition_counts[partition] += 1

    duration = time.perf_counter() - started_at

    summary = {
        "capture_file": str(capture_file),
        "source": source,
        "total_messages": total_messages,
        "topic_counts": dict(topic_counts),
        "partition_counts": {
            str(p): partition_counts[p]
            for p in range(6)
        },
        "unique_products": len(product_counts),
        "routing_errors": dict(routing_errors),
        "payload_mismatches": payload_mismatches,
        "timestamp_mismatches": timestamp_mismatches,
        "source_mismatches": source_mismatches,
        "duration_seconds": round(duration, 3),
        "validation_mps": round(
            total_messages / duration, 2
        ) if duration else 0
    }

    print(json.dumps(summary, indent=2))

    assert sum(topic_counts.values()) == total_messages
    assert payload_mismatches == 0
    assert timestamp_mismatches == 0
    assert source_mismatches == 0

    print("\nAll preservation assertions passed.")

    assert topic_counts[DLQ_TOPIC] == 0, (
        "Unexpected messages routed to DLQ"
    )

    print("All routing assertions passed.")


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "capture_file",
        type=Path
    )

    parser.add_argument(
        "--source",
        required=True,
        choices=[EXCHANGE_SOURCE, ADVANCED_SOURCE]
    )

    args = parser.parse_args()

    validate_capture(
        args.capture_file,
        args.source
    )