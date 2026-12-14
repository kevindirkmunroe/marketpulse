import argparse
import json
from collections import Counter
from pathlib import Path

from ingestion.profiling.partitioning import get_partition


def profile_capture(path, partition_count):

    partitions = [
        {
            "records": 0,
            "bytes": 0,
            "snapshot_levels": 0,
            "incremental_updates": 0,
            "products": Counter()
        }
        for _ in range(partition_count)
    ]

    skipped = 0
    multi_product_envelopes = 0

    def record(product, payload, snapshot_levels=0, updates=0):

        partition_id = get_partition(
            product,
            partition_count
        )

        partition = partitions[partition_id]

        payload_bytes = len(
            json.dumps(
                payload,
                separators=(",", ":"),
                ensure_ascii=False
            ).encode("utf-8")
        )

        partition["records"] += 1
        partition["bytes"] += payload_bytes
        partition["snapshot_levels"] += snapshot_levels
        partition["incremental_updates"] += updates
        partition["products"][product] += 1

    with Path(path).open(encoding="utf-8") as file:

        for line in file:

            payload = json.loads(line)["payload"]

            # Coinbase Advanced Trade
            if payload.get("channel") == "l2_data":

                events = payload.get("events", [])

                products = {
                    event.get("product_id")
                    for event in events
                    if event.get("product_id")
                }

                if len(products) > 1:
                    multi_product_envelopes += 1

                for product in products:

                    product_events = [
                        event for event in events
                        if event.get("product_id") == product
                    ]

                    product_payload = {
                        **payload,
                        "events": product_events
                    }

                    snapshot_levels = sum(
                        len(event.get("updates", []))
                        for event in product_events
                        if event.get("type") == "snapshot"
                    )

                    updates = sum(
                        len(event.get("updates", []))
                        for event in product_events
                        if event.get("type") == "update"
                    )

                    record(
                        product,
                        product_payload,
                        snapshot_levels,
                        updates
                    )

            # Coinbase Exchange
            elif payload.get("type") in {
                "match",
                "ticker",
                "last_match"
            }:

                product = payload.get("product_id")

                if product:
                    record(product, payload)
                else:
                    skipped += 1

            else:
                skipped += 1

    return {
        "partitions": partitions,
        "skipped": skipped,
        "multi_product_envelopes": multi_product_envelopes
    }

def print_report(result):

    partitions = result["partitions"]

    print(
        f"\n{'Partition':<12}"
        f"{'Records':>12}"
        f"{'MiB':>12}"
        f"{'Snapshots':>12}"
        f"{'Updates':>12}"
    )

    print("-" * 60)

    for index, partition in enumerate(partitions):

        print(
            f"{index:<12}"
            f"{partition['records']:>12,}"
            f"{partition['bytes'] / 1048576:>12.2f}"
            f"{partition['snapshot_levels']:>12,}"
            f"{partition['incremental_updates']:>12,}"
        )

        products = ", ".join(
            sorted(partition["products"])
        )

        print(f"  Products: {products or 'None'}")

    print("\n--- Workload Skew ---")

    for metric in (
        "records",
        "bytes",
        "snapshot_levels",
        "incremental_updates"
    ):

        values = [
            partition[metric]
            for partition in partitions
        ]

        total = sum(values)

        if total == 0:
            continue

        mean = total / len(values)
        maximum = max(values)
        busiest = values.index(maximum)

        print(f"\nMetric: {metric}")
        print(f"  Total: {total:,}")
        print(f"  Busiest partition: {busiest}")
        print(f"  Maximum: {maximum:,}")
        print(f"  Mean: {mean:,.2f}")
        print(f"  Max/mean: {maximum / mean:.2f}x")
        print(f"  Busiest share: {maximum / total:.2%}")

    print(
        f"\nSkipped envelopes: "
        f"{result['skipped']:,}"
    )

    print(
        f"Multi-product envelopes: "
        f"{result['multi_product_envelopes']:,}"
    )


if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="Kafka partition workload profiler"
    )

    parser.add_argument("capture_file")

    parser.add_argument(
        "--partitions",
        type=int,
        default=6
    )

    args = parser.parse_args()

    if args.partitions <= 0:
        parser.error("--partitions must be positive")

    print(f"Capture: {args.capture_file}")
    print(f"Partitions: {args.partitions}")

    result = profile_capture(
        args.capture_file,
        args.partitions
    )

    print_report(result)
