import math

from collections import deque


class LatencyTracker:

    def __init__(self, window_size: int = 10000):

        if window_size <= 0:
            raise ValueError("window_size must be positive")

        self.samples = deque(maxlen=window_size)

        self.count = 0
        self.total = 0.0
        self.maximum = 0.0

    def record(self, latency_ms: float):

        if not math.isfinite(latency_ms) or latency_ms < 0:
            raise ValueError("Invalid latency")

        self.samples.append(latency_ms)

        self.count += 1
        self.total += latency_ms
        self.maximum = max(self.maximum, latency_ms)

    @staticmethod
    def _percentile(sorted_samples, percentile):

        if not sorted_samples:
            return None

        index = math.ceil(
            percentile / 100 * len(sorted_samples)
        ) - 1

        return sorted_samples[max(0, index)]

    def summary(self) -> dict:

        ordered = sorted(self.samples)

        def rounded(value):
            return round(value, 3) if value is not None else None

        return {
            "lifetime_count": self.count,
            "lifetime_average_ms": rounded(
                self.total / self.count
            ) if self.count else None,
            "lifetime_max_ms": rounded(
                self.maximum
            ) if self.count else None,
            "window_capacity": self.samples.maxlen,
            "window_sample_count": len(ordered),
            "window_p50_ms": rounded(
                self._percentile(ordered, 50)
            ),
            "window_p95_ms": rounded(
                self._percentile(ordered, 95)
            ),
            "window_p99_ms": rounded(
                self._percentile(ordered, 99)
            )
        }