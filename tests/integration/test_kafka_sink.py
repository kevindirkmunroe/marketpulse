import asyncio
import json
from pathlib import Path

from ingestion.producers.kafka_sink import KafkaSink


async def main():

    config = json.loads(
        Path("ingestion/config/kafka.json").read_text()
    )

    sink = KafkaSink(config)

    products = [
        "BTC-USD",
        "ETH-USD",
        "SOL-USD"
    ]

    messages_per_product = 100

    try:
        for sequence in range(messages_per_product):

            for product in products:

                await sink.write(
                    topic="market.test.messaging",
                    key=product,
                    payload={
                        "type": "kafka_sink_test",
                        "product_id": product,
                        "sequence": sequence
                    }
                )

        print("Before flush:")
        print(json.dumps(sink.summary(), indent=2))

    finally:
        await asyncio.to_thread(sink.close)

    summary = sink.summary()

    print("\nAfter flush:")
    print(json.dumps(summary, indent=2))

    expected = len(products) * messages_per_product

    assert summary["enqueued"] == expected
    assert summary["delivered"] == expected
    assert summary["failed"] == 0
    assert summary["rejected"] == 0
    assert summary["pending"] == 0

    print("\nAll delivery assertions passed.")


if __name__ == "__main__":
    asyncio.run(main())
