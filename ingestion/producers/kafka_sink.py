import asyncio
import json
import time

from collections import defaultdict

from confluent_kafka import Producer

from ingestion.profiling.latency_tracker import LatencyTracker


class KafkaSink:

    def __init__(self, config: dict):

        self.enqueued = 0
        self.delivered = 0
        self.failed = 0
        self.rejected = 0

        self.enqueued_bytes = 0
        self.queue_full_events = 0
        self.pending_high_water_mark = 0
        self.backpressure_wait_seconds = 0.0

        self.latency = LatencyTracker(window_size=10000)

        self.topic_metrics = defaultdict(
            lambda: {
                "enqueued": 0,
                "delivered": 0,
                "failed": 0,
                "rejected": 0,
                "enqueued_bytes": 0
            }
        )

        self.native_stats = {}
        self.native_stats_received = 0

        self.closed = False
        self.started_at = time.monotonic()

        self.last_interval_at = self.started_at
        self.last_interval_enqueued = 0
        self.last_interval_delivered = 0

        producer_config = {
            **config,
            "stats_cb": self._on_statistics
        }

        self.producer = Producer(producer_config)

    @property
    def pending(self):

        return (
            self.enqueued
            - self.delivered
            - self.failed
        )

    def _on_delivery(self, err, msg):

        topic = msg.topic()

        if err is not None:

            self.failed += 1
            self.topic_metrics[topic]["failed"] += 1

            print(
                f"Kafka delivery failed: "
                f"topic={topic}, "
                f"key={msg.key()}, "
                f"error={err}"
            )

            return

        self.delivered += 1
        self.topic_metrics[topic]["delivered"] += 1

        latency_ms = msg.latency() * 1000

        self.latency.record(latency_ms)

    def _on_statistics(self, stats_json):

        stats = json.loads(stats_json)

        self.native_stats_received += 1

        self.native_stats = {
            "timestamp": stats.get("time"),
            "msg_cnt": stats.get("msg_cnt"),
            "msg_size": stats.get("msg_size"),
            "msg_max": stats.get("msg_max"),
            "msg_size_max": stats.get("msg_size_max"),
            "txmsgs": stats.get("txmsgs"),
            "txmsg_bytes": stats.get("txmsg_bytes"),
            "brokers": {
                name: {
                    "state": broker.get("state"),
                    "outbuf_cnt": broker.get("outbuf_cnt"),
                    "waitresp_cnt": broker.get("waitresp_cnt"),
                    "txretries": broker.get("txretries"),
                    "txerrs": broker.get("txerrs"),
                    "rtt": broker.get("rtt")
                }
                for name, broker
                in stats.get("brokers", {}).items()
            }
        }

    def _reject(self, topic):

        self.rejected += 1
        self.topic_metrics[topic]["rejected"] += 1

    async def write(
        self,
        topic: str,
        key: str | None,
        payload: dict,
        queue_timeout_seconds: float = 10.0
    ):

        if self.closed:
            raise RuntimeError("KafkaSink is closed")

        try:

            value = json.dumps(
                payload,
                separators=(",", ":"),
                ensure_ascii=False
            ).encode("utf-8")

        except (TypeError, ValueError):

            self._reject(topic)
            raise

        deadline = (
            time.monotonic() + queue_timeout_seconds
        )

        wait_started_at = None

        try:

            while True:

                try:

                    self.producer.produce(
                        topic=topic,
                        key=key,
                        value=value,
                        on_delivery=self._on_delivery
                    )

                except BufferError:

                    self.queue_full_events += 1

                    if wait_started_at is None:
                        wait_started_at = time.monotonic()

                    self.poll()

                    remaining = deadline - time.monotonic()

                    if remaining <= 0:

                        self._reject(topic)

                        raise TimeoutError(
                            "Kafka producer queue remained full "
                            f"for {queue_timeout_seconds} seconds"
                        )

                    await asyncio.sleep(
                        min(0.01, remaining)
                    )

                    continue

                except Exception:

                    self._reject(topic)
                    raise

                self.enqueued += 1
                self.enqueued_bytes += len(value)

                metrics = self.topic_metrics[topic]

                metrics["enqueued"] += 1
                metrics["enqueued_bytes"] += len(value)

                self.pending_high_water_mark = max(
                    self.pending_high_water_mark,
                    self.pending
                )

                self.poll()

                return

        finally:

            if wait_started_at is not None:

                self.backpressure_wait_seconds += (
                    time.monotonic() - wait_started_at
                )

    def poll(self):

        self.producer.poll(0)

    async def poll_loop(
        self,
        stop_event: asyncio.Event,
        interval_seconds: float = 0.05
    ):

        while not stop_event.is_set():

            self.poll()

            await asyncio.sleep(interval_seconds)

        self.poll()

    def interval_summary(self) -> dict:

        now = time.monotonic()

        duration = now - self.last_interval_at

        enqueued = (
            self.enqueued - self.last_interval_enqueued
        )

        delivered = (
            self.delivered - self.last_interval_delivered
        )

        result = {
            "interval_seconds": round(duration, 3),
            "interval_enqueued": enqueued,
            "interval_delivered": delivered,
            "interval_enqueue_mps": round(
                enqueued / duration, 2
            ) if duration else 0.0,
            "interval_delivery_mps": round(
                delivered / duration, 2
            ) if duration else 0.0,
            "pending": self.pending
        }

        self.last_interval_at = now
        self.last_interval_enqueued = self.enqueued
        self.last_interval_delivered = self.delivered

        return result

    def summary(self) -> dict:

        duration = time.monotonic() - self.started_at

        latency_summary = self.latency.summary()

        return {
            "duration_seconds": round(duration, 3),

            "enqueued": self.enqueued,
            "delivered": self.delivered,
            "failed": self.failed,
            "rejected": self.rejected,

            "pending": self.pending,
            "pending_high_water_mark": (
                self.pending_high_water_mark
            ),

            "queue_full_events": self.queue_full_events,

            "backpressure_wait_seconds": round(
                self.backpressure_wait_seconds, 3
            ),

            "enqueued_bytes": self.enqueued_bytes,

            "average_delivery_latency_ms": (
                latency_summary["lifetime_average_ms"]
                or 0.0
            ),

            "max_delivery_latency_ms": (
                latency_summary["lifetime_max_ms"]
                or 0.0
            ),

            "average_delivery_mps": round(
                self.delivered / duration, 2
            ) if duration else 0.0,

            "latency": latency_summary,

            "topics": {
                topic: dict(metrics)
                for topic, metrics
                in self.topic_metrics.items()
            },

            "native_stats_received": (
                self.native_stats_received
            ),

            "native_stats": self.native_stats
        }

    def close(self, timeout_seconds: float = 30.0):

        self.closed = True

        remaining = self.producer.flush(timeout_seconds)

        if remaining > 0:

            raise TimeoutError(
                f"{remaining} producer queue entries "
                "remain after flush"
            )

        if self.failed > 0:

            raise RuntimeError(
                f"{self.failed} Kafka deliveries failed"
            )