import time
from collections import Counter

from ingestion.validation.classifier import (
    classify,
    EventCategory
)


class StreamProfiler:

    def __init__(self, interval=10):
        self.interval = interval

        self.started_at = time.monotonic()
        self.last_report = self.started_at

        self.total_events = 0
        self.total_bytes = 0

        self.interval_events = 0
        self.interval_market_events = 0

        self.peak_eps = 0

        self.event_types = Counter()
        self.categories = Counter()
        self.products = Counter()

        # Message and event counters
        self.total_market_events = 0
        self.channels = Counter()

        # Order book counters
        self.snapshot_events = 0
        self.snapshot_levels = 0
        self.incremental_events = 0
        self.incremental_updates = 0

        # Payload metrics
        self.snapshot_bytes = 0
        self.incremental_update_bytes = 0
        self.max_payload_bytes = 0
        self.max_snapshot_bytes = 0
        self.max_updates_per_message = 0

        # Per-product metrics
        self.snapshot_levels_by_product = Counter()
        self.updates_by_product = Counter()

        # Interval metrics
        self.interval_updates = 0
        self.peak_interval_ups = 0

    def record_nested_events(self, message, payload_bytes):
        message_updates = 0

        has_snapshot = False
        has_incremental = False

        for event in message.get("events", []):
            event_type = event.get(
                "type",
                message.get("channel", "unknown")
            )

            product = event.get("product_id")

            self.event_types[event_type] += 1

            if classify(message) == EventCategory.MARKET:
                self.total_market_events += 1

                if product:
                    self.products[product] += 1

            # Only interpret updates as order book mutations
            # for Level 2 messages.
            if message.get("channel") != "l2_data":
                continue

            updates = event.get("updates", [])
            update_count = len(updates)

            if event_type == "snapshot":
                has_snapshot = True

                self.snapshot_events += 1
                self.snapshot_levels += update_count

                if product:
                    self.snapshot_levels_by_product[product] += (
                        update_count
                    )

            elif event_type == "update":
                has_incremental = True

                self.incremental_events += 1
                self.incremental_updates += update_count

                message_updates += update_count

                if product:
                    self.updates_by_product[product] += (
                        update_count
                    )

        # Count envelope bytes once, not once per nested event.
        if has_snapshot:
            self.snapshot_bytes += payload_bytes

            self.max_snapshot_bytes = max(
                self.max_snapshot_bytes,
                payload_bytes
            )

        if has_incremental:
            self.incremental_update_bytes += payload_bytes

        self.interval_updates += message_updates

        self.max_updates_per_message = max(
            self.max_updates_per_message,
            message_updates
        )

    def record(self, event, raw_message):
        category = classify(event)
        payload_bytes = len(raw_message.encode("utf-8"))

        self.total_events += 1
        self.interval_events += 1
        self.total_bytes += payload_bytes

        self.max_payload_bytes = max(
            self.max_payload_bytes,
            payload_bytes
        )

        self.categories[category.value] += 1

        if category == EventCategory.MARKET:
            self.interval_market_events += 1

        # Advanced Trade: nested message structure
        if isinstance(event.get("events"), list):
            channel = event.get("channel", "unknown")
            self.channels[channel] += 1

            self.record_nested_events(event, payload_bytes)

        # Exchange: flat message structure
        else:
            event_type = event.get("type", "unknown")
            self.event_types[event_type] += 1

            if category == EventCategory.MARKET:
                self.total_market_events += 1

                product = event.get("product_id")

                if product:
                    self.products[product] += 1

        now = time.monotonic()

        if now - self.last_report >= self.interval:
            self.report()

    def report(self):
        now = time.monotonic()
        elapsed = now - self.last_report

        if elapsed <= 0:
            return

        mps = self.interval_events / elapsed
        market_mps = self.interval_market_events / elapsed
        ups = self.interval_updates / elapsed

        self.peak_eps = max(self.peak_eps, mps)

        self.peak_interval_ups = max(
            self.peak_interval_ups,
            ups
        )

        print(
            f"Messages: {self.total_events:,} | "
            f"MPS: {mps:.2f} | "
            f"Market MPS: {market_mps:.2f} | "
            f"UPS: {ups:.2f} | "
            f"Peak MPS: {self.peak_eps:.2f} | "
            f"Peak UPS: {self.peak_interval_ups:.2f}"
        )

        self.interval_events = 0
        self.interval_market_events = 0
        self.interval_updates = 0

        self.last_report = now

    def summary(self):
        elapsed = time.monotonic() - self.started_at
        duration = max(elapsed, 0.001)

        average_mps = self.total_events / duration

        average_payload = (
                self.total_bytes / max(self.total_events, 1)
        )

        market_messages = self.categories[
            EventCategory.MARKET.value
        ]

        operational_messages = self.categories[
            EventCategory.OPERATIONAL.value
        ]

        return {
            "duration_seconds": round(elapsed, 2),

            # Legacy metrics for backward compatibility
            "total_events": self.total_events,
            "average_eps": round(average_mps, 2),
            "average_market_eps": round(
                market_messages / duration, 2
            ),
            "average_operational_eps": round(
                operational_messages / duration, 2
            ),
            "peak_interval_eps": round(self.peak_eps, 2),

            # Explicit transport metrics
            "total_messages": self.total_events,
            "total_bytes": self.total_bytes,
            "average_mps": round(average_mps, 2),
            "average_market_mps": round(
                market_messages / duration, 2
            ),
            "peak_interval_mps": round(self.peak_eps, 2),
            "average_payload_bytes": round(
                average_payload, 2
            ),
            "average_bytes_per_second": round(
                self.total_bytes / duration, 2
            ),
            "max_payload_bytes": self.max_payload_bytes,

            # Business event metrics
            "total_market_events": self.total_market_events,
            "average_market_events_per_second": round(
                self.total_market_events / duration, 2
            ),
            "event_types": dict(self.event_types),
            "categories": dict(self.categories),
            "channels": dict(self.channels),
            "market_events_by_product": dict(self.products),
            "trades_per_second": round(
                self.event_types["match"] / duration, 2
            ),

            # Level 2 snapshot metrics
            "snapshot_events": self.snapshot_events,
            "snapshot_levels": self.snapshot_levels,
            "snapshot_bytes": self.snapshot_bytes,
            "max_snapshot_bytes": self.max_snapshot_bytes,
            "snapshot_levels_by_product": dict(
                self.snapshot_levels_by_product
            ),

            # Level 2 incremental metrics
            "incremental_events": self.incremental_events,
            "incremental_updates": self.incremental_updates,
            "incremental_update_bytes": (
                self.incremental_update_bytes
            ),
            "average_incremental_bytes_per_second": round(
                self.incremental_update_bytes / duration, 2
            ),
            "average_ups": round(
                self.incremental_updates / duration, 2
            ),
            "peak_interval_ups": round(
                self.peak_interval_ups, 2
            ),
            "average_updates_per_event": round(
                self.incremental_updates
                / max(self.incremental_events, 1), 2
            ),
            "max_updates_per_message": (
                self.max_updates_per_message
            ),
            "updates_by_product": dict(
                self.updates_by_product
            )
        }

