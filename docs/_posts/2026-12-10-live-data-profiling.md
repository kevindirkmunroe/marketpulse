---
layout: post
title: "Day 02 — Live Data Profiling & Capacity Planning"
categories: [devlog]
tags: [python, streaming, profiling, data-quality]
excerpt: "Building the ingestion and profiling pipeline, capturing over 111,000 live market events across three experiments, and discovering structural data skew, bursty workloads, and implications for Kafka partitioning."
---

## Objective

Characterize the live Coinbase feed before selecting Kafka infrastructure and partitioning strategies.

## Implementation highlights

- Externalized WebSocket configuration and validated subscription acknowledgments.
- Captured raw events as JSONL with UTC ingestion timestamps for future replay.
- Classified market, operational, control and unknown events.
- Implemented interval throughput reporting and persistent session summaries.
- Added a configurable capture duration and average market/operational EPS metrics.

## Benchmark results

All experiments targeted 900 seconds. A and B froze prematurely; C completed normally.

| Metric | A: 3 pairs | B: 10 pairs | C: 20 pairs |
|---|---:|---:|---:|
| Duration (s) | 730.55 | 728.60 | 900.16 |
| Total events | 24,984 | 28,455 | 57,611 |
| Market events | 22,910 | 21,174 | 39,610 |
| Average EPS | 34.20 | 39.05 | 64.00 |
| Market EPS | 31.36 | 29.06 | 44.00 |
| Operational EPS | 2.84 | 9.99 | 20.00 |
| Peak interval EPS | 118.98 | 161.24 | 261.56 |
| Mean payload (bytes) | 327.75 | 288.73 | 276.06 |
| Trades/sec | 15.68 | 14.52 | 21.98 |
| Source payload (MB) | 8.19 | 8.22 | 15.90 |

Total captured: **111,050 events and 32.31 MB of source payload** (not actual JSONL disk usage).

## Findings

- **Bursty traffic:** Experiment C peaked at 4.09 times its average rate.
- **Structural skew:** BTC represented 75.2%, 65.5% and 62.4% of market messages across the three runs.
- **Dynamic skew:** Product rates changed between runs; partition capacity cannot be based solely on a short baseline.
- **Operational overhead:** Heartbeats increased roughly linearly with product count. C received 18,000 heartbeats.
- **Overlapping representations:** Ticker and match counts closely correspond; count executed trades using match events only. Initial last_match messages are not new trades.
- **Controlled subset analysis:** Within C, the original 3, original 10 and all 20 products contributed 35.20, 40.20 and 44.00 market EPS respectively. This removes temporal confounding for subset contributions, but is not an independent subscription-performance test.

At 64 EPS and 276.06 bytes/message, projected uncompressed source payload is 1.53 GB/day and 5.53 million messages/day. These are extrapolations, not sustained measurements.

## Architectural decisions

Begin with product_id partitioning, monitor per-partition lag and throughput, and retain replay data. Investigate key salting and two-stage Flink aggregation if hot keys exceed processing capacity. Preserve ordered state for order book reconstruction. Proposed Kafka starting point: six partitions, 1,000 EPS sustained design target and 5,000 EPS replay stress target; none is validated capacity yet.

## Known issues

**MP-001:** Runs A and B froze around 730 seconds. Root cause unknown; investigation deferred. C completed 900 seconds. No claim of loss-free ingestion is made.

**MP-002:** Public subscriptions exclude order book snapshots and updates and order lifecycle events. Current trade analytics remain viable, but liquidity depth and detailed order behavior cannot be reconstructed. Authenticated access and its requirements remain unverified.

## Next steps

Day 02B: investigate restricted authenticated access and profile richer order book channels before proceeding to Day 03 Kafka infrastructure. Keep the public feed as a baseline.

## Technical recipe

[Day 02 — Live Data Profiling: Step-by-Step Guide]({{ '/recipes/day-02-data-profiling/' | relative_url }}) — implementation, experiment inputs, complete results, troubleshooting and engineering Q&A.
