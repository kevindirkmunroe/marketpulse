import asyncio
import json

from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from ingestion.producers.kafka_sink import KafkaSink
from ingestion.producers.validated_router import ValidatedRouter
from ingestion.producers.message_router import DLQ_TOPIC


async def main():

    config = json.loads(
        Path("ingestion/config/kafka.json").read_text()
    )

    router = ValidatedRouter()

    test_run_id = str(uuid4())
    timestamp = datetime.now(timezone.utc).isoformat()

    experiments = [
        {
            "name": "negative_trade_price",
            "source": "coinbase_exchange",
            "expected_stage": "validation",
            "expected_code": "semantic_decimal_out_of_range",
            "expected_path": "$.payload.price",
            "expected_topic": "market.raw.trades",
            "expected_key": "BTC-USD",
            "payload": {
                "type": "match",
                "product_id": "BTC-USD",
                "trade_id": 123456789,
                "price": "-100.00",
                "size": "0.01",
                "side": "buy",
                "time": timestamp
            }
        },
        {
            "name": "negative_orderbook_quantity",
            "source": "coinbase_advanced",
            "expected_stage": "validation",
            "expected_code": "semantic_decimal_out_of_range",
            "expected_path":
                "$.payload.events[0].updates[0].new_quantity",
            "expected_topic": "market.raw.orderbook",
            "expected_key": "BTC-USD",
            "payload": {
                "channel": "l2_data",
                "timestamp": timestamp,
                "sequence_num": 1,
                "events": [
                    {
                        "type": "update",
                        "product_id": "BTC-USD",
                        "updates": [
                            {
                                "side": "bid",
                                "event_time": timestamp,
                                "price_level": "100.00",
                                "new_quantity": "-0.5"
                            }
                        ]
                    }
                ]
            }
        },
        {
            "name": "unsupported_exchange_event",
            "source": "coinbase_exchange",
            "expected_stage": "routing",
            "expected_code": "unsupported_exchange_event_type",
            "expected_path": "$.payload",
            "expected_topic": None,
            "expected_key": None,
            "payload": {
                "type": "unsupported_test_event",
                "product_id": "BTC-USD"
            }
        }
    ]

    print(f"Test run ID: {test_run_id}")

    sink = KafkaSink(config)

    try:
        for experiment in experiments:

            print(f"\nExperiment: {experiment['name']}")

            payload = deepcopy(experiment["payload"])

            payload["_test_metadata"] = {
                "synthetic": True,
                "test_run_id": test_run_id,
                "experiment": experiment["name"]
            }

            original_payload = deepcopy(payload)

            routed = router.route(
                source=experiment["source"],
                event=payload,
                ingested_at=timestamp
            )

            dead_letter = routed.payload

            assert routed.topic == DLQ_TOPIC
            assert routed.key == experiment["source"]

            assert dead_letter["schema_version"] == 1
            assert dead_letter["source"] == experiment["source"]
            assert dead_letter["ingested_at"] == timestamp

            assert dead_letter["failure_stage"] == (
                experiment["expected_stage"]
            )

            assert dead_letter["original_topic"] == (
                experiment["expected_topic"]
            )

            assert dead_letter["original_key"] == (
                experiment["expected_key"]
            )

            assert dead_letter["payload"] == original_payload
            assert payload == original_payload

            assert any(
                error["code"] == experiment["expected_code"]
                and error["path"] == experiment["expected_path"]
                for error in dead_letter["errors"]
            )

            rejected_at = datetime.fromisoformat(
                dead_letter["rejected_at"]
            )

            assert rejected_at >= datetime.fromisoformat(timestamp)

            print(json.dumps(dead_letter, indent=2))

            await sink.write(
                topic=routed.topic,
                key=routed.key,
                payload=dead_letter
            )

            print("Routing and preservation assertions passed.")

    finally:
        await asyncio.to_thread(sink.close)

    summary = sink.summary()

    print("\n--- DLQ DELIVERY SUMMARY ---")
    print(json.dumps(summary, indent=2))

    expected = len(experiments)

    assert summary["enqueued"] == expected
    assert summary["delivered"] == expected
    assert summary["failed"] == 0
    assert summary["rejected"] == 0
    assert summary["pending"] == 0

    assert set(summary["topics"]) == {DLQ_TOPIC}
    assert summary["topics"][DLQ_TOPIC]["delivered"] == expected

    print(f"\nTest run ID: {test_run_id}")
    print("All DLQ delivery assertions passed.")


if __name__ == "__main__":
    asyncio.run(main())