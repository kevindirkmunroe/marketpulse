import argparse
import asyncio
import json
import websockets
import ssl
import certifi

from datetime import datetime, timezone
from pathlib import Path

from ingestion.producers.file_sink import FileSink
from ingestion.producers.kafka_sink import KafkaSink

from ingestion.producers.message_router import (
    ADVANCED_SOURCE,
    DLQ_TOPIC
)
from ingestion.producers.validated_router import ValidatedRouter

from ingestion.profiling.profiler import StreamProfiler


CONFIG_DIR = (
    Path(__file__).resolve().parent.parent
    / "config"
)

CONFIG_PATH = CONFIG_DIR / "coinbase_advanced.json"
KAFKA_CONFIG_PATH = CONFIG_DIR / "kafka.json"

with CONFIG_PATH.open() as f:
    config = json.load(f)


async def subscribe(ws):

    for channel in config["channels"]:

        subscription = {
            "type": "subscribe",
            "channel": channel
        }

        if channel != "heartbeats":
            subscription["product_ids"] = config["product_ids"]

        await ws.send(json.dumps(subscription))

        print(f"Subscription requested: {channel}")


async def stream(
    duration_seconds: int,
    enable_kafka: bool = False
):

    profiler = StreamProfiler(interval=10)

    kafka_sink = None
    router = None
    poll_task = None

    stop_event = asyncio.Event()

    seen_event_types = set()
    initialized_products = set()

    capture_completed = False

    file_sink = FileSink("data/raw/coinbase_advanced")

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
                    config["url"],
                    max_size=16 * 1024 * 1024,
                    ssl=ssl_context
                ) as ws:

                    print(
                        "Connected to Coinbase Advanced Trade"
                    )

                    await subscribe(ws)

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
                                source=ADVANCED_SOURCE,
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

                        if (
                            event.get("type") == "error"
                            or event.get("channel") == "error"
                        ):
                            raise RuntimeError(str(event))

                        for item in event.get("events", []):

                            event_type = item.get(
                                "type",
                                event.get("channel", "unknown")
                            )

                            if event_type not in seen_event_types:

                                seen_event_types.add(event_type)

                                print(
                                    f"First event: {event_type}"
                                )

                            if (
                                event.get("channel") == "l2_data"
                                and event_type == "snapshot"
                            ):

                                product_id = item.get("product_id")

                                if (
                                    product_id
                                    and product_id not in initialized_products
                                ):

                                    initialized_products.add(
                                        product_id
                                    )

                                    print(
                                        f"Initial snapshot received: "
                                        f"{product_id}"
                                    )

                    raise ConnectionError(
                        "WebSocket closed before capture completed"
                    )

        except TimeoutError:

            if not capture_timeout.expired():
                raise

            if "level2" in config["channels"]:

                missing_products = (
                    set(config["product_ids"])
                    - initialized_products
                )

                if missing_products:

                    raise RuntimeError(
                        "Missing initial snapshots: "
                        f"{sorted(missing_products)}"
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

                    summary["source"] = ADVANCED_SOURCE

                    summary["product_ids"] = (
                        config["product_ids"]
                    )

                    summary["initialized_products"] = sorted(
                        initialized_products
                    )

                    summary["kafka_enabled"] = enable_kafka

                    summary["capture_completed"] = (
                        capture_completed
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

                    print(f"\nCapture saved: {file_sink.path}")
                    print(f"Summary saved: {summary_path}")


if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="Coinbase Advanced Trade Level 2 ingestion"
    )

    parser.add_argument(
        "--duration_seconds",
        type=int,
        default=900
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