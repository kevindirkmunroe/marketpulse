
import argparse
import json

from collections import defaultdict
from decimal import Decimal


def analyze_snapshots(path):
    snapshots = defaultdict(list)

    with open(path, encoding="utf-8") as f:
        for line in f:
            payload = json.loads(line)["payload"]

            for event in payload.get("events", []):
                if event.get("type") != "snapshot":
                    continue

                levels = {
                    (
                        update["side"],
                        Decimal(update["price_level"])
                    ): Decimal(update["new_quantity"])
                    for update in event["updates"]
                }

                snapshots[event["product_id"]].append({
                    "timestamp": payload["timestamp"],
                    "sequence": payload["sequence_num"],
                    "levels": levels
                })

    for product, records in snapshots.items():
        if len(records) < 2:
            continue

        for first, second in zip(records, records[1:]):
            a = first["levels"]
            b = second["levels"]

            common = a.keys() & b.keys()
            added = b.keys() - a.keys()
            removed = a.keys() - b.keys()

            changed = {
                key for key in common
                if a[key] != b[key]
            }

            unchanged = common - changed
            union = a.keys() | b.keys()

            overlap = (
                len(common) / max(len(union), 1)
            ) * 100

            print(f"\n--- {product} ---")
            print(f"First snapshot levels: {len(a):,}")
            print(f"Second snapshot levels: {len(b):,}")
            print(f"Common price levels: {len(common):,}")
            print(f"Unchanged quantities: {len(unchanged):,}")
            print(f"Changed quantities: {len(changed):,}")
            print(f"Added price levels: {len(added):,}")
            print(f"Removed price levels: {len(removed):,}")
            print(f"Price level overlap: {overlap:.4f}%")
            print(f"Identical snapshots: {a == b}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("capture_file")
    args = parser.parse_args()

    analyze_snapshots(args.capture_file)

