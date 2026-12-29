from ingestion.producers.message_router import (
    MessageRouter,
    RoutedMessage,
    DLQ_TOPIC
)

from ingestion.producers.dead_letter import (
    build_dead_letter
)

from ingestion.validation.contract_validator import (
    ContractValidator,
    ValidationIssue
)


class ValidatedRouter:

    def __init__(self):

        self.router = MessageRouter()
        self.validator = ContractValidator()

    def route(
        self,
        source: str,
        event: dict,
        ingested_at: str | None = None
    ) -> RoutedMessage:

        routed = self.router.route(
            source=source,
            event=event,
            ingested_at=ingested_at
        )

        if routed.topic == DLQ_TOPIC:

            issue = ValidationIssue(
                code=routed.payload["routing_error"],
                path="$.payload",
                message="Source message failed routing"
            )

            return build_dead_letter(
                routed=routed,
                failure_stage="routing",
                issues=(issue,)
            )

        result = self.validator.validate(routed.payload)

        if not result.valid:

            return build_dead_letter(
                routed=routed,
                failure_stage="validation",
                issues=result.issues
            )

        return routed