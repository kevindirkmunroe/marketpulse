import pytest

from ingestion.producers.message_router import (
    MessageRouter,
    EXCHANGE_SOURCE,
    ADVANCED_SOURCE,
    TRADES_TOPIC,
    ORDERBOOK_TOPIC,
    OPERATIONAL_TOPIC,
    DLQ_TOPIC
)


@pytest.fixture
def router():
    return MessageRouter()


@pytest.mark.parametrize(
    "event_type",
    ["match", "ticker", "last_match"]
)
def test_exchange_market(router, event_type):

    event = {
        "type": event_type,
        "product_id": "BTC-USD"
    }

    result = router.route(EXCHANGE_SOURCE, event)

    assert result.topic == TRADES_TOPIC
    assert result.key == "BTC-USD"
    assert result.payload["payload"] == event


@pytest.mark.parametrize(
    "event_type",
    ["heartbeat", "subscriptions", "error"]
)
def test_exchange_operational(router, event_type):

    result = router.route(
        EXCHANGE_SOURCE,
        {"type": event_type}
    )

    assert result.topic == OPERATIONAL_TOPIC
    assert result.key == EXCHANGE_SOURCE


@pytest.mark.parametrize(
    "event_type",
    ["snapshot", "update"]
)
def test_advanced_market(router, event_type):

    event = {
        "channel": "l2_data",
        "sequence_num": 42,
        "events": [
            {
                "type": event_type,
                "product_id": "ETH-USD",
                "updates": []
            }
        ]
    }

    result = router.route(ADVANCED_SOURCE, event)

    assert result.topic == ORDERBOOK_TOPIC
    assert result.key == "ETH-USD"
    assert result.payload["payload"] == event


@pytest.mark.parametrize(
    "channel",
    ["heartbeats", "subscriptions", "error"]
)
def test_advanced_operational(router, channel):

    result = router.route(
        ADVANCED_SOURCE,
        {"channel": channel}
    )

    assert result.topic == OPERATIONAL_TOPIC
    assert result.key == ADVANCED_SOURCE


def test_advanced_top_level_error(router):

    result = router.route(
        ADVANCED_SOURCE,
        {"type": "error"}
    )

    assert result.topic == OPERATIONAL_TOPIC


def test_multiple_events_same_product(router):

    event = {
        "channel": "l2_data",
        "events": [
            {
                "type": "snapshot",
                "product_id": "BTC-USD"
            },
            {
                "type": "update",
                "product_id": "BTC-USD"
            }
        ]
    }

    result = router.route(ADVANCED_SOURCE, event)

    assert result.topic == ORDERBOOK_TOPIC
    assert result.key == "BTC-USD"
    assert result.payload["payload"] == event


def test_multiple_products(router):

    event = {
        "channel": "l2_data",
        "events": [
            {
                "type": "update",
                "product_id": "BTC-USD"
            },
            {
                "type": "update",
                "product_id": "ETH-USD"
            }
        ]
    }

    result = router.route(ADVANCED_SOURCE, event)

    assert result.topic == DLQ_TOPIC
    assert result.key == ADVANCED_SOURCE
    assert (
        result.payload["routing_error"]
        == "multi_product_envelope"
    )
    assert result.payload["payload"] == event


@pytest.mark.parametrize(
    "source,event,reason",
    [
        (
            EXCHANGE_SOURCE,
            {"type": "match"},
            "missing_or_invalid_product_id"
        ),
        (
            EXCHANGE_SOURCE,
            {"type": "ticker", "product_id": 123},
            "missing_or_invalid_product_id"
        ),
        (
            EXCHANGE_SOURCE,
            {"type": "unexpected"},
            "unsupported_exchange_event_type"
        ),
        (
            ADVANCED_SOURCE,
            {"channel": "unexpected"},
            "unsupported_advanced_channel"
        ),
        (
            ADVANCED_SOURCE,
            {"channel": "l2_data", "events": []},
            "missing_or_invalid_events"
        ),
        (
            ADVANCED_SOURCE,
            {"channel": "l2_data", "events": [None]},
            "invalid_nested_event"
        ),
        (
            ADVANCED_SOURCE,
            {
                "channel": "l2_data",
                "events": [{"type": "update"}]
            },
            "missing_or_invalid_product_id"
        ),
        (
            ADVANCED_SOURCE,
            {
                "channel": "l2_data",
                "events": [
                    {
                        "type": "unexpected",
                        "product_id": "BTC-USD"
                    }
                ]
            },
            "unsupported_level2_event_type"
        ),
        (
            "unknown",
            {},
            "unknown_source"
        ),
        (
            EXCHANGE_SOURCE,
            None,
            "invalid_payload_type"
        )
    ]
)
def test_dead_letter(router, source, event, reason):

    result = router.route(source, event)

    assert result.topic == DLQ_TOPIC
    assert result.payload["routing_error"] == reason
    assert result.payload["payload"] == event


def test_envelope_metadata(router):

    timestamp = "2026-12-16T07:00:00+00:00"

    event = {
        "type": "match",
        "product_id": "BTC-USD"
    }

    result = router.route(
        EXCHANGE_SOURCE,
        event,
        ingested_at=timestamp
    )

    assert result.payload["schema_version"] == 1
    assert result.payload["source"] == EXCHANGE_SOURCE
    assert result.payload["ingested_at"] == timestamp
    assert result.payload["payload"] == event