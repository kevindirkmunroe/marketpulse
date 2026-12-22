---
layout: post
title: "Day 05 — From Data Transportation to Stream Processing"
date: 2026-12-19
excerpt: "MarketPulse moves beyond data ingestion into real-time analytics with Apache Flink, establishing a functional stateful processing baseline with windowed aggregation and end-to-end numerical reconciliation."
---

## Objective

Establish the first functional stateful stream-processing pipeline in MarketPulse using Apache Flink.

Consume live Coinbase Exchange messages from Kafka, deserialize and filter trade events, aggregate trading activity by product using ten-second tumbling windows, and validate the resulting counts against the original source capture.

## Introduction

The previous stages of MarketPulse established source connectivity, workload characterization, Kafka infrastructure and reliable producer integration.

Day 05 introduces the first downstream analytical application. Rather than simply transporting market data, the platform now maintains state and computes derived information from a continuous stream.

Following the baseline-first development philosophy established in MP-ADR-004, this implementation deliberately uses processing-time windows, single-task parallelism and console output. More sophisticated processing semantics will be introduced after establishing a functional reference implementation.

## Infrastructure

Apache Flink was deployed locally using Docker Compose and connected to the existing MarketPulse Kafka network.

| Component | Configuration |
|---|---|
| Apache Flink | 2.1.0 |
| Java | OpenJDK 17 |
| Kafka Connector | 5.0.0-2.1 |
| Kafka Broker | 3.9.1 |
| JobManagers | 1 |
| TaskManagers | 1 |
| Task Slots | 2 |
| Application Parallelism | 1 |
| JobManager Process Memory | 1024 MiB |
| TaskManager Process Memory | 1536 MiB |

Initial combined container memory utilization for Kafka and Flink was approximately 1.38 GiB.

## Application Architecture

The initial application consists of the following logical processing stages:

```text
Coinbase Exchange
       |
Python Ingestion
       |
Apache Kafka
market.raw.trades
       |
Flink Kafka Source
       |
Deserialize and Filter
       |
Key By Product
       |
10-Second Tumbling Window
       |
Incremental Trade Count
       |
Console Output
```

The application consumes versioned MarketPulse envelopes and converts qualifying Coinbase `match` messages into typed Java trade events.

Ticker and last-match messages are excluded because they do not represent independent new trades.

Trade prices and quantities are represented using `BigDecimal` to preserve decimal precision.

## Stateful Aggregation

Trade events are partitioned logically by product identifier and assigned to ten-second processing-time tumbling windows.

An incremental aggregation function maintains a count rather than retaining every individual trade in the window.

A window-processing function attaches the product identifier, window start and window end to the aggregate result.

Only populated windows emit results.

## Implementation Validation

Fourteen unit tests were implemented and passed successfully.

| Test Suite | Tests | Failures |
|---|---:|---:|
| TradeEventParserTest | 8 | 0 |
| TradeCountAggregateTest | 6 | 0 |
| Total | 14 | 0 |

These tests establish parser and aggregation-function correctness independently of the Flink runtime.

Runtime validation subsequently confirmed that the deployed execution graph contained the intended keyed window aggregation.

## Engineering Challenges

### Host Suspension and Application Availability

Two early Flink application failures were associated with TaskManager heartbeat timeouts.

Comparison of Flink logs with macOS power-management logs revealed a strong temporal relationship between host sleep/wake transitions and heartbeat failures.

The containers remained operational without recorded restarts or out-of-memory termination. The TaskManager re-registered, but the failed application did not automatically resume.

For the local development baseline, idle sleep was temporarily prevented using `caffeinate -i`.

This established an important distinction between infrastructure availability and application availability.

### Deployment Verification

During development, a newly submitted application continued to execute the previous processing graph despite successful compilation and unit testing.

Inspection of the saved Java source and compiled bytecode confirmed that the window aggregation implementation was present.

The problem was resolved by deploying the shaded artifact under a distinct filename and inspecting the resulting execution graph.

The precise cause of the stale deployment was not conclusively established.

Execution-graph verification is now part of the deployment validation procedure.

## End-to-End Experiment

A live Coinbase Exchange capture was performed across twenty products.

| Metric | Result |
|---|---:|
| Capture Duration | 30.29 seconds |
| Total Source Messages | 1,161 |
| Kafka Acknowledgements | 1,161 |
| Kafka Delivery Failures | 0 |
| Kafka Rejected Messages | 0 |
| Kafka Pending Messages | 0 |
| Operational and Control Messages | 581 |
| Raw Market Messages | 580 |
| Ticker Messages | 290 |
| Last-Match Messages | 20 |
| Qualifying Match Messages | 270 |
| Producer p95 Delivery Latency | 51.927 ms |

The expected Flink aggregate count was therefore 270.

### Window Results

All timestamps are UTC.

| Window Start | Window End | Trade Count |
|---|---|---:|
| 08:10:30 | 08:10:40 | 23 |
| 08:10:40 | 08:10:50 | 26 |
| 08:10:50 | 08:11:00 | 139 |
| 08:11:00 | 08:11:10 | 82 |
| Total | | 270 |

The capture began at approximately 08:10:36 UTC, resulting in four populated processing-time windows.

An initial reconciliation query incorrectly restricted results to the 08:11 minute and returned only 82 trades. Expanding the query to include the complete capture interval resolved the apparent discrepancy.

The final aggregate count exactly matched the number of qualifying source messages.

## Final Application Status

Following completion of ingestion and window emission, the Flink cluster reported:

- One registered TaskManager.
- Two total task slots.
- One available task slot.
- One running application.
- No additional application failures during final validation.

## Results

The first MarketPulse stateful stream-processing pipeline successfully demonstrated:

- Independent Kafka producer and consumer lifecycles.
- Typed market-event deserialization.
- Semantic trade filtering.
- Product-keyed stateful aggregation.
- Processing-time window assignment and emission.
- Exact aggregate count reconciliation for an isolated live capture.

## Limitations

This experiment establishes numerical consistency for the observed workload. It does not establish individual trade identity preservation, exactly-once processing, sustained throughput, fault tolerance or event-time correctness.

Checkpointing, watermark strategies, state backend optimization, order book reconstruction and persistent analytical output remain deferred.

## Conclusion

Day 05 establishes the first functional analytical pipeline in MarketPulse.

The platform can now transform continuous market activity into derived analytical results using stateful stream processing.

This implementation will serve as the reference baseline for subsequent correctness, reliability and performance enhancements.

## Supporting Documentation

- [Day 05 Implementation Recipe]({{ '/recipes/day-05-flink-stream-processing/' | relative_url }})
- [Day 05 Engineering Findings]({{ '/benchmarks/day-05-stream-processing/' | relative_url }})
- [MP-ADR-005 — Processing-Time Baseline]({{ '/decisions/005-processing-time-baseline/' | relative_url }})

Next: [Day 06 — From Stream Processing to Persistent Intelligence]({{ '/devlog/2026/12/21/analytical-storage.html' | relative_url }})