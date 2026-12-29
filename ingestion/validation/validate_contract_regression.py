import argparse
import json
import time

from collections import Counter
from copy import deepcopy
from pathlib import Path

from ingestion.producers.message_router import (
    MessageRouter,
    DLQ_TOPIC,
    EXCHANGE_SOURCE,
    ADVANCED_SOURCE
)

from ingestion.producers.validated_router import (
    ValidatedRouter
)


def validate_capture(path: Path, source: str) -> dict:

    reference_router = MessageRouter()
    validated_router = ValidatedRouter()

    reference_topics = Counter()
    validated_topics = Counter()
    mismatches = Counter()
    rejection_errors = Counter()

    total = 0

    start = time.perf_counter()

    with path.open(encoding="utf-8") as f:

        for line in f:

            record = json.loads(line)

            event = record["payload"]
            ingested_at = record["ingested_at"]

            original = deepcopy(event)

            reference = reference_router.route(
                source=source,
                event=event,
                ingested_at=ingested_at
            )

            actual = validated_router.route(
                source=source,
                event=event,
                ingested_at=ingested_at
            )

            total += 1

            reference_topics[reference.topic] += 1
            validated_topics[actual.topic] += 1

            if reference.topic != actual.topic:
                mismatches["topic"] += 1

            if reference.key != actual.key:
                mismatches["key"] += 1

            if reference.payload != actual.payload:
                mismatches["envelope"] += 1

            if actual.payload["payload"] != original:
                mismatches["payload_preservation"] += 1

            if actual.payload["ingested_at"] != ingested_at:
                mismatches["timestamp_preservation"] += 1

            if actual.payload["source"] != source:
                mismatches["source_preservation"] += 1

            if event != original:
                mismatches["source_mutation"] += 1

            if actual.topic == DLQ_TOPIC:

                for error in actual.payload["errors"]:

                    rejection_errors[error["code"]] += 1

    elapsed = time.perf_counter() - start

    summary = {
        "source": source,
        "capture": str(path),
        "total_messages": total,
        "reference_topics": dict(reference_topics),
        "validated_topics": dict(validated_topics),
        "mismatches": dict(mismatches),
        "rejection_errors": dict(rejection_errors),
        "total_rejected": validated_topics[DLQ_TOPIC],
        "elapsed_seconds": round(elapsed, 3),
        "messages_per_second": (
            round(total / elapsed, 2)
            if elapsed > 0 else 0
        )
    }

    print(json.dumps(summary, indent=2))

    assert total > 0, "Empty historical capture"

    assert total == sum(reference_topics.values())

    assert total == sum(validated_topics.values())

    assert not mismatches, "Regression mismatches detected"

    assert validated_topics[DLQ_TOPIC] == 0, (
        "Historical messages rejected"
    )

    return summary


if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="Historical contract regression testing"
    )

    parser.add_argument(
        "--source",
        required=True,
        choices=[EXCHANGE_SOURCE, ADVANCED_SOURCE]
    )

    parser.add_argument(
        "--path",
        required=True,
        type=Path
    )

    args = parser.parse_args()

    validate_capture(
        path=args.path,
        source=args.source
    )