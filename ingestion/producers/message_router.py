from dataclasses import dataclass
from datetime import datetime, timezone


TRADES_TOPIC = "market.raw.trades"
ORDERBOOK_TOPIC = "market.raw.orderbook"
OPERATIONAL_TOPIC = "market.operational"
DLQ_TOPIC = "market.dlq"

EXCHANGE_SOURCE = "coinbase_exchange"
ADVANCED_SOURCE = "coinbase_advanced"


@dataclass(frozen=True)
class RoutedMessage:
    topic: str
    key: str
    payload: dict


class MessageRouter:

    def route(
        self,
        source: str,
        event: dict,
        ingested_at: str | None = None
    ) -> RoutedMessage:

        envelope = {
            "schema_version": 1,
            "source": source,
            "ingested_at": (
                ingested_at
                or datetime.now(timezone.utc).isoformat()
            ),
            "payload": event
        }

        if not isinstance(event, dict):
            return self._dead_letter(
                source, envelope, "invalid_payload_type"
            )

        if source == EXCHANGE_SOURCE:
            return self._route_exchange(envelope)

        if source == ADVANCED_SOURCE:
            return self._route_advanced(envelope)

        return self._dead_letter(
            source, envelope, "unknown_source"
        )

    @staticmethod
    def _valid_product_id(product_id) -> bool:
        return (
            isinstance(product_id, str)
            and bool(product_id.strip())
        )

    def _route_exchange(
        self,
        envelope: dict
    ) -> RoutedMessage:

        event = envelope["payload"]
        event_type = event.get("type")

        if event_type in ("match", "ticker", "last_match"):

            product_id = event.get("product_id")

            if not self._valid_product_id(product_id):
                return self._dead_letter(
                    EXCHANGE_SOURCE,
                    envelope,
                    "missing_or_invalid_product_id"
                )

            return RoutedMessage(
                topic=TRADES_TOPIC,
                key=product_id,
                payload=envelope
            )

        if event_type in (
            "heartbeat",
            "subscriptions",
            "error"
        ):
            return RoutedMessage(
                topic=OPERATIONAL_TOPIC,
                key=EXCHANGE_SOURCE,
                payload=envelope
            )

        return self._dead_letter(
            EXCHANGE_SOURCE,
            envelope,
            "unsupported_exchange_event_type"
        )

    def _route_advanced(
        self,
        envelope: dict
    ) -> RoutedMessage:

        event = envelope["payload"]
        channel = event.get("channel")

        if (
            channel in (
                "heartbeats",
                "subscriptions",
                "error"
            )
            or event.get("type") == "error"
        ):
            return RoutedMessage(
                topic=OPERATIONAL_TOPIC,
                key=ADVANCED_SOURCE,
                payload=envelope
            )

        if channel != "l2_data":
            return self._dead_letter(
                ADVANCED_SOURCE,
                envelope,
                "unsupported_advanced_channel"
            )

        events = event.get("events")

        if not isinstance(events, list) or not events:
            return self._dead_letter(
                ADVANCED_SOURCE,
                envelope,
                "missing_or_invalid_events"
            )

        product_ids = set()

        for nested_event in events:

            if not isinstance(nested_event, dict):
                return self._dead_letter(
                    ADVANCED_SOURCE,
                    envelope,
                    "invalid_nested_event"
                )

            if nested_event.get("type") not in (
                "snapshot", "update"
            ):
                return self._dead_letter(
                    ADVANCED_SOURCE,
                    envelope,
                    "unsupported_level2_event_type"
                )

            product_id = nested_event.get("product_id")

            if not self._valid_product_id(product_id):
                return self._dead_letter(
                    ADVANCED_SOURCE,
                    envelope,
                    "missing_or_invalid_product_id"
                )

            product_ids.add(product_id)

        if len(product_ids) != 1:
            return self._dead_letter(
                ADVANCED_SOURCE,
                envelope,
                "multi_product_envelope"
            )

        return RoutedMessage(
            topic=ORDERBOOK_TOPIC,
            key=next(iter(product_ids)),
            payload=envelope
        )

    def _dead_letter(
        self,
        source: str,
        envelope: dict,
        reason: str
    ) -> RoutedMessage:

        return RoutedMessage(
            topic=DLQ_TOPIC,
            key=source,
            payload={
                **envelope,
                "routing_error": reason
            }
        )