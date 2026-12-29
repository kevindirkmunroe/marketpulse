from dataclasses import asdict
from datetime import datetime, timezone

from ingestion.producers.message_router import (
    DLQ_TOPIC,
    RoutedMessage
)

from ingestion.validation.contract_validator import (
    ValidationIssue
)


def build_dead_letter(
    routed: RoutedMessage,
    failure_stage: str,
    issues: tuple[ValidationIssue, ...]
) -> RoutedMessage:

    envelope = routed.payload

    already_routed_to_dlq = routed.topic == DLQ_TOPIC

    dead_letter = {
        "schema_version": 1,
        "source": envelope["source"],
        "ingested_at": envelope["ingested_at"],
        "rejected_at": datetime.now(timezone.utc).isoformat(),
        "failure_stage": failure_stage,
        "original_topic": (
            None if already_routed_to_dlq
            else routed.topic
        ),
        "original_key": (
            None if already_routed_to_dlq
            else routed.key
        ),
        "errors": [
            asdict(issue) for issue in issues
        ],
        "payload": envelope["payload"]
    }

    return RoutedMessage(
        topic=DLQ_TOPIC,
        key=envelope["source"],
        payload=dead_letter
    )
