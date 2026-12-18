import pytest

from ingestion.profiling.latency_tracker import LatencyTracker


def test_empty_tracker():

    tracker = LatencyTracker()
    summary = tracker.summary()

    assert summary["lifetime_count"] == 0
    assert summary["lifetime_average_ms"] is None
    assert summary["window_p95_ms"] is None


def test_known_distribution():

    tracker = LatencyTracker()

    for latency in range(1, 101):
        tracker.record(latency)

    summary = tracker.summary()

    assert summary["lifetime_count"] == 100
    assert summary["lifetime_average_ms"] == 50.5
    assert summary["lifetime_max_ms"] == 100
    assert summary["window_p50_ms"] == 50
    assert summary["window_p95_ms"] == 95
    assert summary["window_p99_ms"] == 99


def test_bounded_window():

    tracker = LatencyTracker(window_size=5)

    for latency in range(1, 11):
        tracker.record(latency)

    summary = tracker.summary()

    assert summary["lifetime_count"] == 10
    assert summary["lifetime_average_ms"] == 5.5
    assert summary["window_sample_count"] == 5
    assert summary["window_p50_ms"] == 8
    assert summary["window_p95_ms"] == 10


def test_lifetime_max_preserved():

    tracker = LatencyTracker(window_size=3)

    for latency in [1000, 1, 2, 3]:
        tracker.record(latency)

    summary = tracker.summary()

    assert summary["lifetime_max_ms"] == 1000
    assert summary["window_p99_ms"] == 3


@pytest.mark.parametrize(
    "latency",
    [-1, float("inf"), float("nan")]
)
def test_invalid_latency(latency):

    tracker = LatencyTracker()

    with pytest.raises(ValueError):
        tracker.record(latency)


def test_invalid_window_size():

    with pytest.raises(ValueError):
        LatencyTracker(window_size=0)