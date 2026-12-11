import asyncio
import json
import websockets
import ssl
import certifi
import argparse

from pathlib import Path

from ingestion.producers.file_sink import FileSink
from ingestion.profiling.profiler import StreamProfiler


CONFIG_PATH = (
    Path(__file__).resolve().parent.parent
    / "config"
    / "coinbase.json"
)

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
    ssl_context = ssl.create_default_context(cafile=certifi.where())
    async with websockets.connect(WS_URL, ssl=ssl_context) as ws:
        await ws.send(json.dumps(SUBSCRIPTION))

        print("Connected to Coinbase WebSocket")

        async for message in ws:
            event = json.loads(message)
            print(json.dumps(event))


async def stream():

    sink = FileSink("data/raw/coinbase")
    profiler = StreamProfiler(interval=10)

    try:
        ssl_context = ssl.create_default_context(cafile=certifi.where())
        async with websockets.connect(WS_URL, ssl=ssl_context) as ws:
            await ws.send(json.dumps(SUBSCRIPTION))

            print("Connected to Coinbase")

            async for message in ws:

                event = json.loads(message)

                sink.write(event)
                profiler.record(event, message)

                event_type = event.get("type")

                if event_type == "error":
                    raise RuntimeError(str(event))

                elif event_type == "subscriptions":
                    validate_subscriptions(event)
                    print("All subscriptions confirmed")

    finally:

        sink.close()

        if profiler.interval_events:
            profiler.report()

        summary = profiler.summary()

        print("\n--- SESSION SUMMARY ---")
        print(json.dumps(summary, indent=2))

        summary_path = sink.path.with_suffix(
            ".summary.json"
        )

        summary_path.write_text(
            json.dumps(summary, indent=2),
            encoding="utf-8"
        )


async def run(duration_seconds):

    try:
        await asyncio.wait_for(
            stream(),
            timeout=duration_seconds
        )
    except asyncio.TimeoutError:
        print(f"\nCompleted {duration_seconds}-second capture")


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

    args = parser.parse_args()

    if args.duration_seconds <= 0:
        parser.error("duration_seconds must be positive")

    try:
        asyncio.run(run(args.duration_seconds))
    except KeyboardInterrupt:
        print("\nStream stopped manually")