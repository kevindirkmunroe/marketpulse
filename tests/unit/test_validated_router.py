from copy import deepcopy

import pytest

from ingestion.producers.validated_router import (
    ValidatedRouter
)

from ingestion.producers.message_router import (
    EXCHANGE_SOURCE,
    ADVANCED_SOURCE,
    TRADES_TOPIC,
    ORDERBOOK_TOPIC,
    DLQ_TOPIC
)


INGESTED_AT = "2026-12-26T21:26:24.135556+00:00"


@pytest.fixture(scope="module")
def router():
    return ValidatedRouter()


@pytest.fixture
def trade():
    return {
        "type": "match",
        "product_id": "SOL-USD",
        "trade_id": 368188810,
        "price": "59.91",
        "size": "2.50375563",
        "side": "buy",
        "time": "2026-12-26T21:26:24.013547Z"
    }


@pytest.fixture
def level2():
    return {
        "channel": "l2_data",
        "timestamp": "2026-12-12T06:29:08.135559097Z",
        "sequence_num": 8,
        "events": [
            {
                "type": "update",
                "product_id": "SOL-USD",
                "updates": [
                    {
                        "side": "bid",
                        "event_time": "2026-12-12T06:29:08.107701Z",
                        "price_level": "50.65",
                        "new_quantity": "0"
                    }
                ]
            }
        ]
    }

def test_valid_trade_routing(router, trade):

    routed = router.route(
        EXCHANGE_SOURCE,
        trade,
        INGESTED_AT
    )

    assert routed.topic == TRADES_TOPIC
    assert routed.key == "SOL-USD"
    assert routed.payload["payload"] == trade
    assert routed.payload["ingested_at"] == INGESTED_AT
    assert "failure_stage" not in routed.payload


def test_valid_level2_routing(router, level2):

    routed = router.route(
        ADVANCED_SOURCE,
        level2,
        INGESTED_AT
    )

    assert routed.topic == ORDERBOOK_TOPIC
    assert routed.key == "SOL-USD"
    assert routed.payload["payload"] == level2
    assert routed.payload["ingested_at"] == INGESTED_AT

def test_validation_failure(router, trade):

    trade["price"] = "-59.91"

    routed = router.route(
        EXCHANGE_SOURCE,
        trade,
        INGESTED_AT
    )

    dlq = routed.payload

    assert routed.topic == DLQ_TOPIC
    assert routed.key == EXCHANGE_SOURCE

    assert dlq["failure_stage"] == "validation"
    assert dlq["original_topic"] == TRADES_TOPIC
    assert dlq["original_key"] == "SOL-USD"
    assert dlq["payload"] == trade
    assert dlq["ingested_at"] == INGESTED_AT
    assert dlq["rejected_at"]

    assert dlq["errors"][0]["code"] == (
        "semantic_decimal_out_of_range"
    )

    assert dlq["errors"][0]["path"] == "$.payload.price"


def test_routing_failure(router, trade):

    trade["type"] = "unknown"

    routed = router.route(
        EXCHANGE_SOURCE,
        trade,
        INGESTED_AT
    )

    dlq = routed.payload

    assert routed.topic == DLQ_TOPIC
    assert dlq["failure_stage"] == "routing"
    assert dlq["original_topic"] is None
    assert dlq["original_key"] is None
    assert dlq["payload"] == trade

    assert dlq["errors"][0]["code"] == (
        "unsupported_exchange_event_type"
    )

def test_multiple_validation_errors(router, trade):

    trade["price"] = "-1"
    trade["size"] = "0"

    routed = router.route(
        EXCHANGE_SOURCE,
        trade,
        INGESTED_AT
    )

    assert routed.topic == DLQ_TOPIC

    paths = {
        error["path"]
        for error in routed.payload["errors"]
    }

    assert paths == {
        "$.payload.price",
        "$.payload.size"
    }

def test_invalid_level2_routing(router, level2):

    level2["events"][0]["updates"][0]["new_quantity"] = "-1"

    routed = router.route(
        ADVANCED_SOURCE,
        level2,
        INGESTED_AT
    )

    dlq = routed.payload

    assert routed.topic == DLQ_TOPIC
    assert dlq["failure_stage"] == "validation"
    assert dlq["original_topic"] == ORDERBOOK_TOPIC
    assert dlq["original_key"] == "SOL-USD"

    assert dlq["errors"][0]["path"] == (
        "$.payload.events[0].updates[0].new_quantity"
    )

@pytest.mark.parametrize("price", ["59.91", "-59.91"])
def test_source_payload_not_mutated(router, trade, price):

    trade["price"] = price

    original = deepcopy(trade)

    routed = router.route(
        EXCHANGE_SOURCE,
        trade,
        INGESTED_AT
    )

    assert trade == original
    assert routed.payload["payload"] == original
