import asyncio
import json
import websockets
import ssl
import certifi
import argparse

from datetime import datetime, timezone
from pathlib import Path

from ingestion.producers.file_sink import FileSink
from ingestion.producers.kafka_sink import KafkaSink

from ingestion.producers.message_router import (
    EXCHANGE_SOURCE,
    DLQ_TOPIC
)
from ingestion.producers.validated_router import ValidatedRouter

from ingestion.profiling.profiler import StreamProfiler


CONFIG_DIR = (
    Path(__file__).resolve().parent.parent
    / "config"
)

CONFIG_PATH = CONFIG_DIR / "coinbase.json"
KAFKA_CONFIG_PATH = CONFIG_DIR / "kafka.json"

with CONFIG_PATH.open() as f:
    config = json.load(f)

WS_URL = config["url"]

SUBSCRIPTION = {
    "type": "subscribe",
    "product_ids": config["product_ids"],
    "channels": config["channels"]
}


def validate_subscriptions(event):

    confirmed = {
        (channel["name"], product)
        for channel in event.get("channels", [])
        for product in channel.get("product_ids", [])
    }

    requested = {
        (channel, product)
        for channel in SUBSCRIPTION["channels"]
        for product in SUBSCRIPTION["product_ids"]
    }

    missing = requested - confirmed

    if missing:
        raise RuntimeError(
            f"Missing subscriptions: {missing}"
        )


async def stream_test():

    ssl_context = ssl.create_default_context(
        cafile=certifi.where()
    )

    async with websockets.connect(
        WS_URL,
        ssl=ssl_context
    ) as ws:

        await ws.send(json.dumps(SUBSCRIPTION))

        print("Connected to Coinbase WebSocket")

        async for message in ws:

            event = json.loads(message)

            print(json.dumps(event))


async def stream(
    duration_seconds: int,
    enable_kafka: bool = False
):

    profiler = StreamProfiler(interval=10)

    kafka_sink = None
    router = None
    poll_task = None

    stop_event = asyncio.Event()

    subscriptions_confirmed = False
    capture_completed = False

    file_sink = FileSink("data/raw/coinbase")

    try:

        if enable_kafka:

            with KAFKA_CONFIG_PATH.open() as f:
                kafka_config = json.load(f)

            kafka_sink = KafkaSink(kafka_config)

            router = ValidatedRouter()

            poll_task = asyncio.create_task(
                kafka_sink.poll_loop(stop_event)
            )

            print("Kafka publishing enabled")

        else:

            print("File-only capture mode")

        ssl_context = ssl.create_default_context(
            cafile=certifi.where()
        )

        capture_timeout = asyncio.timeout(
            duration_seconds
        )

        try:

            async with capture_timeout:

                async with websockets.connect(
                    WS_URL,
                    ssl=ssl_context
                ) as ws:

                    await ws.send(
                        json.dumps(SUBSCRIPTION)
                    )

                    print("Connected to Coinbase")

                    async for message in ws:

                        ingested_at = (
                            datetime.now(timezone.utc)
                            .isoformat()
                        )

                        event = json.loads(message)

                        file_sink.write(
                            event,
                            ingested_at=ingested_at
                        )

                        profiler.record(event, message)

                        if kafka_sink is not None:

                            routed = router.route(
                                source=EXCHANGE_SOURCE,
                                event=event,
                                ingested_at=ingested_at
                            )

                            await kafka_sink.write(
                                topic=routed.topic,
                                key=routed.key,
                                payload=routed.payload
                            )

                            if routed.topic == DLQ_TOPIC:
                                failure_stage = routed.payload["failure_stage"]
                                errors = routed.payload["errors"]

                                error_details = "; ".join(
                                    f"{error['code']} at {error['path']}: "
                                    f"{error['message']}"
                                    for error in errors
                                )

                                raise RuntimeError(
                                    f"Message rejected during {failure_stage}: "
                                    f"{error_details}"
                                )

                            if kafka_sink.failed > 0:

                                raise RuntimeError(
                                    "Kafka delivery failure detected"
                                )

                            if poll_task.done():

                                poll_task.result()

                                raise RuntimeError(
                                    "Kafka polling task stopped unexpectedly"
                                )

                        event_type = event.get("type")

                        if event_type == "error":

                            raise RuntimeError(str(event))

                        elif event_type == "subscriptions":

                            validate_subscriptions(event)

                            subscriptions_confirmed = True

                            print("All subscriptions confirmed")

                    raise ConnectionError(
                        "Coinbase WebSocket closed unexpectedly"
                    )

        except TimeoutError:

            if not capture_timeout.expired():
                raise

            if not subscriptions_confirmed:

                raise RuntimeError(
                    "Capture ended without subscription confirmation"
                )

            capture_completed = True

            print(
                f"\nCompleted {duration_seconds}-second capture"
            )

    finally:

        try:

            file_sink.close()

        finally:

            try:

                if poll_task is not None:

                    stop_event.set()

                    await poll_task

            finally:

                try:

                    if kafka_sink is not None:

                        print("\nFlushing Kafka producer...")

                        await asyncio.to_thread(
                            kafka_sink.close
                        )

                finally:

                    if profiler.interval_events:
                        profiler.report()

                    summary = profiler.summary()

                    summary["source"] = EXCHANGE_SOURCE
                    summary["kafka_enabled"] = enable_kafka
                    summary["capture_completed"] = (
                        capture_completed
                    )

                    summary["subscriptions_confirmed"] = (
                        subscriptions_confirmed
                    )

                    if kafka_sink is not None:

                        summary["kafka"] = (
                            kafka_sink.summary()
                        )

                    print("\n--- SESSION SUMMARY ---")

                    print(json.dumps(
                        summary,
                        indent=2
                    ))

                    summary_path = file_sink.path.with_suffix(
                        ".summary.json"
                    )

                    summary_path.write_text(
                        json.dumps(summary, indent=2),
                        encoding="utf-8"
                    )

                    print(f"\nSummary saved: {summary_path}")


if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="Coinbase live market data ingestion"
    )

    parser.add_argument(
        "--duration_seconds",
        type=int,
        default=900,
        help="Capture duration in seconds (default: 900)"
    )

    parser.add_argument(
        "--kafka",
        action="store_true",
        help="Enable Kafka publishing"
    )

    args = parser.parse_args()

    if args.duration_seconds <= 0:
        parser.error("duration_seconds must be positive")

    try:

        asyncio.run(
            stream(
                duration_seconds=args.duration_seconds,
                enable_kafka=args.kafka
            )
        )

    except KeyboardInterrupt:

        print("\nStream stopped manually")