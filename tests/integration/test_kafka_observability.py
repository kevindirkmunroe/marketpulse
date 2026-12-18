import asyncio
import json
import time
import uuid

from pathlib import Path

from ingestion.producers.kafka_sink import KafkaSink
from ingestion.profiling.latency_tracker import LatencyTracker


PRODUCTS = [
    "BTC-USD",
    "ETH-USD",
    "SOL-USD"
]

TOPIC = "market.test.messaging"

TARGET_MPS = 200
WARMUP_SECONDS = 5
MEASUREMENT_SECONDS = 30
IDLE_SECONDS = 12


async def publish_phase(
    sink,
    phase,
    duration_seconds,
    run_id,
    sequence_start=0
):

    total_records = TARGET_MPS * duration_seconds

    started_at = time.monotonic()

    next_report_at = started_at + 5

    for i in range(total_records):

        sequence = sequence_start + i

        product = PRODUCTS[sequence % len(PRODUCTS)]

        scheduled_at = started_at + i / TARGET_MPS

        delay = scheduled_at - time.monotonic()

        if delay > 0:
            await asyncio.sleep(delay)

        await sink.write(
            topic=TOPIC,
            key=product,
            payload={
                "type": "observability_test",
                "run_id": run_id,
                "phase": phase,
                "product_id": product,
                "sequence": sequence
            }
        )

        if time.monotonic() >= next_report_at:

            print(
                f"\n{phase.upper()} INTERVAL:"
            )

            print(json.dumps(
                sink.interval_summary(),
                indent=2
            ))

            next_report_at += 5

    remaining = (
        started_at
        + duration_seconds
        - time.monotonic()
    )

    if remaining > 0:
        await asyncio.sleep(remaining)

    elapsed = time.monotonic() - started_at

    print(f"\n{phase.upper()} COMPLETE:")

    print(json.dumps({
        "records": total_records,
        "duration_seconds": round(elapsed, 3),
        "actual_enqueue_mps": round(
            total_records / elapsed, 2
        ),
        "interval": sink.interval_summary()
    }, indent=2))


async def wait_for_delivery(
    sink,
    timeout_seconds=10
):

    deadline = (
        time.monotonic() + timeout_seconds
    )

    while sink.pending > 0:

        if time.monotonic() >= deadline:
            raise TimeoutError(
                "Pending deliveries did not drain"
            )

        await asyncio.sleep(0.05)

    if sink.failed > 0:
        raise RuntimeError(
            f"{sink.failed} deliveries failed"
        )


async def main():

    config = json.loads(
        Path("ingestion/config/kafka.json").read_text()
    )

    sink = KafkaSink(config)

    run_id = str(uuid.uuid4())

    stop_event = asyncio.Event()

    poll_task = asyncio.create_task(
        sink.poll_loop(stop_event)
    )

    warmup_records = (
        TARGET_MPS * WARMUP_SECONDS
    )

    measurement_records = (
        TARGET_MPS * MEASUREMENT_SECONDS
    )

    try:

        print("Run ID:", run_id)

        print("\nStarting warm-up phase...")

        await publish_phase(
            sink,
            phase="warmup",
            duration_seconds=WARMUP_SECONDS,
            run_id=run_id
        )

        await wait_for_delivery(sink)

        warmup_latency = sink.latency.summary()

        print("\nWARM-UP LATENCY:")

        print(json.dumps(
            warmup_latency,
            indent=2
        ))

        # Use a separate latency measurement window
        # for steady-state publishing.

        lifetime_tracker = sink.latency

        sink.latency = LatencyTracker(
            window_size=10000
        )

        sink.interval_summary()

        print("\nStarting measurement phase...")

        await publish_phase(
            sink,
            phase="measurement",
            duration_seconds=MEASUREMENT_SECONDS,
            run_id=run_id,
            sequence_start=warmup_records
        )

        await wait_for_delivery(sink)

        measurement_latency = sink.latency.summary()

        print("\nMEASUREMENT LATENCY:")

        print(json.dumps(
            measurement_latency,
            indent=2
        ))

        # Restore lifetime latency accounting.
        # All measurement samples fit in the window.

        for sample in sink.latency.samples:
            lifetime_tracker.record(sample)

        sink.latency = lifetime_tracker

        sink.interval_summary()

        stats_before_idle = (
            sink.native_stats_received
        )

        print("\nStarting idle phase...")

        await asyncio.sleep(IDLE_SECONDS)

        stats_after_idle = (
            sink.native_stats_received
        )

        print("\nIDLE PHASE RESULTS:")

        print(json.dumps({
            "idle_seconds": IDLE_SECONDS,
            "stats_before_idle": stats_before_idle,
            "stats_after_idle": stats_after_idle,
            "stats_received_during_idle": (
                stats_after_idle - stats_before_idle
            ),
            "interval": sink.interval_summary()
        }, indent=2))

    finally:

        stop_event.set()

        await poll_task

        await asyncio.to_thread(sink.close)

    summary = sink.summary()

    print("\nFINAL PRODUCER SUMMARY:")

    print(json.dumps(summary, indent=2))

    expected = warmup_records + measurement_records

    assert summary["enqueued"] == expected
    assert summary["delivered"] == expected
    assert summary["failed"] == 0
    assert summary["rejected"] == 0
    assert summary["pending"] == 0

    assert warmup_latency["lifetime_count"] == (
        warmup_records
    )

    assert measurement_latency["lifetime_count"] == (
        measurement_records
    )

    assert summary["latency"]["lifetime_count"] == (
        expected
    )

    assert summary["native_stats_received"] > 0

    assert stats_after_idle > stats_before_idle

    print("\nAll observability assertions passed.")


if __name__ == "__main__":
    asyncio.run(main())