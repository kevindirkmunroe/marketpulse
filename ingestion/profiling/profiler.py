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

    def record(self, event, raw_message):

        category = classify(event)

        self.total_events += 1
        self.interval_events += 1

        self.total_bytes += len(
            raw_message.encode("utf-8")
        )

        self.event_types[
            event.get("type", "unknown")
        ] += 1

        self.categories[category.value] += 1

        if category == EventCategory.MARKET:
            self.interval_market_events += 1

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

        eps = self.interval_events / elapsed

        market_eps = (
            self.interval_market_events / elapsed
        )

        self.peak_eps = max(self.peak_eps, eps)

        print(
            f"Total: {self.total_events:,} | "
            f"EPS: {eps:.2f} | "
            f"Market EPS: {market_eps:.2f} | "
            f"Peak EPS: {self.peak_eps:.2f}"
        )

        self.interval_events = 0
        self.interval_market_events = 0
        self.last_report = now

    def summary(self):

        elapsed = time.monotonic() - self.started_at

        avg_eps = self.total_events / max(elapsed, 0.001)

        avg_size = (
            self.total_bytes / max(self.total_events, 1)
        )

        return {
            "duration_seconds": round(elapsed, 2),
            "total_events": self.total_events,
            "total_bytes": self.total_bytes,
            "average_eps": round(avg_eps, 2),
            "average_market_eps": round(self.categories[EventCategory.MARKET.value]/ max(elapsed, 0.001),2),
            "average_operational_eps": round(self.categories[EventCategory.OPERATIONAL.value]/ max(elapsed, 0.001),2),
            "peak_interval_eps": round(self.peak_eps, 2),
            "average_payload_bytes": round(avg_size, 2),
            "event_types": dict(self.event_types),
            "categories": dict(self.categories),
            "market_events_by_product": dict(self.products),
            "trades_per_second": round(
                self.event_types["match"]
                / max(elapsed, 0.001),
                2
            )
        }
