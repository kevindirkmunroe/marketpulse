import argparse
import asyncio
import json
import time
import websockets
import ssl
import certifi


from pathlib import Path
from collections import Counter
from ingestion.producers.file_sink import FileSink
from ingestion.profiling.profiler import StreamProfiler

CONFIG_PATH = (
    Path(__file__).resolve().parent.parent
    / "config"
    / "coinbase_advanced.json"
)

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



async def stream(duration_seconds):
    sink = FileSink("data/raw/coinbase_advanced")
    profiler = StreamProfiler(interval=10)

    seen_event_types = set()

    try:
        ssl_context = ssl.create_default_context(cafile=certifi.where())
        async with websockets.connect(
            config["url"],
            max_size=16 * 1024 * 1024,
            ssl=ssl_context
        ) as ws:

            print("Connected to Coinbase Advanced Trade")

            await subscribe(ws)

            capture_timeout = asyncio.timeout(
                duration_seconds
            )

            try:
                async with capture_timeout:
                    async for message in ws:
                        event = json.loads(message)

                        sink.write(event)
                        profiler.record(event, message)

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

                                print(f"First event: {event_type}")

                    raise ConnectionError(
                        "WebSocket closed before capture completed"
                    )

            except TimeoutError:
                if not capture_timeout.expired():
                    raise

                print(
                    f"Completed {duration_seconds}-second capture"
                )

    finally:
        sink.close()

        if profiler.interval_events:
            profiler.report()

        summary = profiler.summary()

        summary["source"] = "coinbase_advanced"
        summary["product_ids"] = config["product_ids"]

        print("\n--- SESSION SUMMARY ---")
        print(json.dumps(summary, indent=2))

        summary_path = sink.path.with_suffix(".summary.json")

        summary_path.write_text(
            json.dumps(summary, indent=2),
            encoding="utf-8"
        )

        print(f"\nCapture saved to: {sink.path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Coinbase Advanced Trade Level 2 ingestion"
    )

    parser.add_argument(
        "--duration_seconds",
        type=int,
        default=900
    )

    args = parser.parse_args()

    if args.duration_seconds <= 0:
        parser.error("duration_seconds must be positive")

    try:
        asyncio.run(stream(args.duration_seconds))
    except KeyboardInterrupt:
        print("\nStream stopped manually")