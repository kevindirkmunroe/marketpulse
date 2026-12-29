from copy import deepcopy

import pytest

from ingestion.validation.contract_validator import (
    ContractValidator
)


@pytest.fixture(scope="module")
def validator():
    return ContractValidator()


@pytest.fixture
def trade_envelope():
    return {
        "schema_version": 1,
        "source": "coinbase_exchange",
        "ingested_at": "2026-12-26T21:26:24.135556+00:00",
        "payload": {
            "type": "match",
            "product_id": "SOL-USD",
            "trade_id": 368188810,
            "price": "59.91",
            "size": "2.50375563",
            "side": "buy",
            "time": "2026-12-26T21:26:24.013547Z"
        }
    }


@pytest.fixture
def level2_envelope():
    return {
        "schema_version": 1,
        "source": "coinbase_advanced",
        "ingested_at": "2026-12-12T06:29:08.140000+00:00",
        "payload": {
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
    }

def test_valid_envelope(validator, trade_envelope):
    assert validator.validate(trade_envelope).valid


@pytest.mark.parametrize(
    "field,value,expected_code",
    [
        ("schema_version", 2, "schema_const"),
        ("schema_version", 1.0, "semantic_integer_representation"),
        ("source", "unknown", "schema_enum"),
        ("ingested_at", "invalid", "schema_format"),
        ("payload", [], "schema_type")
    ]
)
def test_invalid_envelope(
    validator,
    trade_envelope,
    field,
    value,
    expected_code
):
    trade_envelope[field] = value

    result = validator.validate(trade_envelope)

    assert not result.valid
    assert expected_code in {
        issue.code for issue in result.issues
    }

@pytest.mark.parametrize(
    "field,value,expected_code",
    [
        ("price", "-1", "semantic_decimal_out_of_range"),
        ("price", "0", "semantic_decimal_out_of_range"),
        ("price", "NaN", "semantic_non_finite_decimal"),
        ("price", "Infinity", "semantic_non_finite_decimal"),
        ("price", "abc", "semantic_invalid_decimal"),
        ("price", "1_000", "semantic_invalid_decimal"),
        ("price", 59.91, "schema_type"),
        ("size", "-1", "semantic_decimal_out_of_range"),
        ("size", "0", "semantic_decimal_out_of_range"),
        ("trade_id", "123", "schema_type"),
        ("trade_id", 123.0, "semantic_integer_representation"),
        ("side", "unknown", "schema_enum"),
        ("time", "invalid", "schema_format"),
        ("product_id", "SOLUSD", "schema_pattern")
    ]
)
def test_invalid_trade(
    validator,
    trade_envelope,
    field,
    value,
    expected_code
):
    trade_envelope["payload"][field] = value

    result = validator.validate(trade_envelope)

    assert not result.valid

    assert any(
        issue.code == expected_code
        and issue.path == f"$.payload.{field}"
        for issue in result.issues
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("price", "5.991e1"),
        ("size", "0.00000001"),
        ("type", "last_match")
    ]
)
def test_valid_trade_variations(
    validator,
    trade_envelope,
    field,
    value
):
    trade_envelope["payload"][field] = value

    assert validator.validate(trade_envelope).valid


@pytest.mark.parametrize(
    "field,value",
    [
        ("new_quantity", "0"),
        ("new_quantity", "12.5"),
        ("side", "bid"),
        ("side", "offer")
    ]
)
def test_valid_price_level(
    validator,
    level2_envelope,
    field,
    value
):
    update = level2_envelope["payload"]["events"][0]["updates"][0]
    update[field] = value

    assert validator.validate(level2_envelope).valid


@pytest.mark.parametrize(
    "field,value,expected_code",
    [
        ("new_quantity", "-1", "semantic_decimal_out_of_range"),
        ("new_quantity", "NaN", "semantic_non_finite_decimal"),
        ("price_level", "0", "semantic_decimal_out_of_range"),
        ("price_level", "-50.65", "semantic_decimal_out_of_range"),
        ("price_level", 50.65, "schema_type"),
        ("side", "ask", "schema_enum"),
        ("event_time", "invalid", "schema_format")
    ]
)
def test_invalid_price_level(
    validator,
    level2_envelope,
    field,
    value,
    expected_code
):
    update = level2_envelope["payload"]["events"][0]["updates"][0]
    update[field] = value

    result = validator.validate(level2_envelope)

    assert not result.valid

    expected_path = (
        f"$.payload.events[0].updates[0].{field}"
    )

    assert any(
        issue.code == expected_code
        and issue.path == expected_path
        for issue in result.issues
    )

@pytest.mark.parametrize(
    "mutate,expected_code",
    [
        (
            lambda p: p.update(events=[]),
            "schema_minItems"
        ),
        (
            lambda p: p["events"][0].update(updates=[]),
            "schema_minItems"
        ),
        (
            lambda p: p["events"][0].update(type="unknown"),
            "schema_enum"
        ),
        (
            lambda p: p.update(channel="unknown"),
            "unsupported_contract"
        ),
        (
            lambda p: p.update(sequence_num=-1),
            "schema_minimum"
        ),
        (
            lambda p: p["events"][0]["updates"][0].pop(
                "new_quantity"
            ),
            "schema_required"
        ),
        (
            lambda p: p["events"][0].update(product_id="SOLUSD"),
            "schema_pattern"
        )
    ]
)
def test_invalid_level2_container(
    validator,
    level2_envelope,
    mutate,
    expected_code
):
    mutate(level2_envelope["payload"])

    result = validator.validate(level2_envelope)

    assert not result.valid

    assert expected_code in {
        issue.code for issue in result.issues
    }


def test_validation_traverses_all_price_levels(
    validator,
    level2_envelope
):
    event = level2_envelope["payload"]["events"][0]

    template = deepcopy(event["updates"][0])
    template["new_quantity"] = "12.5"

    event["updates"] = [
        deepcopy(template) for _ in range(5)
    ]

    event["updates"][4]["new_quantity"] = "-1"

    result = validator.validate(level2_envelope)

    assert not result.valid
    assert len(result.issues) == 1

    issue = result.issues[0]

    assert issue.code == "semantic_decimal_out_of_range"

    assert issue.path == (
        "$.payload.events[0].updates[4].new_quantity"
    )

@pytest.mark.parametrize(
    "price,expected",
    [
        ("59.91", True),
        ("0", False),
        ("-1", False),
        ("NaN", False)
    ]
)
def test_ticker_price(
    validator,
    trade_envelope,
    price,
    expected
):
    trade_envelope["payload"] = {
        "type": "ticker",
        "product_id": "SOL-USD",
        "price": price
    }

    assert validator.validate(trade_envelope).valid == expected


@pytest.mark.parametrize(
    "volume,expected",
    [
        ("0", True),
        ("1000.25", True),
        ("-1", False)
    ]
)
def test_ticker_volume(
    validator,
    trade_envelope,
    volume,
    expected
):
    trade_envelope["payload"] = {
        "type": "ticker",
        "product_id": "SOL-USD",
        "price": "59.91",
        "volume_24h": volume
    }

    assert validator.validate(trade_envelope).valid == expected

@pytest.mark.parametrize(
    "payload",
    [
        {
            "type": "heartbeat",
            "product_id": "SOL-USD",
            "sequence": 12345,
            "last_trade_id": 67890,
            "time": "2026-12-26T21:26:24Z"
        },
        {
            "type": "subscriptions",
            "channels": [
                {
                    "name": "matches",
                    "product_ids": ["SOL-USD"]
                }
            ]
        },
        {
            "type": "error",
            "message": "Invalid subscription"
        }
    ]
)
def test_exchange_operational_messages(
    validator,
    trade_envelope,
    payload
):
    trade_envelope["payload"] = deepcopy(payload)

    assert validator.validate(trade_envelope).valid

@pytest.mark.parametrize(
    "payload",
    [
        {
            "channel": "heartbeats",
            "timestamp": "2026-12-12T06:29:08.997650233Z",
            "sequence_num": 108,
            "events": [
                {
                    "current_time": (
                        "2026-12-12 06:29:08.994406596 "
                        "+0000 UTC m=+166881.282777680"
                    ),
                    "heartbeat_counter": 166881
                }
            ]
        },
        {
            "channel": "subscriptions",
            "timestamp": "2026-12-12T06:29:08.234439887Z",
            "sequence_num": 28,
            "events": [
                {
                    "subscriptions": {
                        "level2": ["SOL-USD", "BTC-USD"]
                    }
                }
            ]
        },
        {
            "type": "error",
            "message": "Invalid subscription"
        },
        {
            "channel": "error",
            "message": "Invalid subscription"
        }
    ]
)
def test_advanced_operational_messages(
    validator,
    level2_envelope,
    payload
):
    level2_envelope["payload"] = deepcopy(payload)

    assert validator.validate(level2_envelope).valid


def test_valid_snapshot(validator, level2_envelope):

    event = level2_envelope["payload"]["events"][0]

    event["type"] = "snapshot"

    event["updates"] = [
        {
            "side": "bid",
            "event_time": "2026-12-12T06:29:08Z",
            "price_level": "50.65",
            "new_quantity": "100"
        },
        {
            "side": "offer",
            "event_time": "2026-12-12T06:29:08Z",
            "price_level": "50.66",
            "new_quantity": "200"
        }
    ]

    assert validator.validate(level2_envelope).valid


