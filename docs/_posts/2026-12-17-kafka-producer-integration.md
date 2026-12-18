---
layout: post
title: "Day 04 — Kafka Producer Integration"
date: 2026-12-17
categories: [engineering, kafka, ingestion]
excerpt: "Integrating live Coinbase market data with Kafka through a reusable Python producer, validating concurrent multi-source ingestion, and establishing a baseline-first engineering methodology."
---

## Objective

Day 04 focused on connecting the live market data ingestion components developed during Day 02 and Day 02B to the Kafka infrastructure established during Day 03.

The objective was to establish a reusable, observable ingestion layer capable of transporting heterogeneous market data while preserving source semantics, product-level ordering, and historical capture capabilities.

## Implementation Checklist

| Step | Description | Status |
|---|---|---|
| 1 | Environment and dependencies | Complete |
| 2 | Producer configuration | Complete |
| 3 | Reusable KafkaSink | Complete |
| 4 | Message routing | Complete |
| 5 | Delivery observability | Complete |
| 6 | Extended standalone producer experiments | Deferred |
| 7 | Coinbase Exchange integration | Complete |
| 8 | Coinbase Advanced Trade integration | Complete |
| 9 | Concurrent live smoke test | Complete |
| 10 | Documentation | Complete |

## Architecture

The ingestion layer now consists of two independent Python connectors sharing common routing and publishing components.

```text
Coinbase Exchange          Coinbase Advanced Trade
        |                            |
    Connector                    Connector
        |                            |
        +--> FileSink                +--> FileSink
        +--> StreamProfiler          +--> StreamProfiler
        |                            |
   MessageRouter                MessageRouter
        |                            |
     KafkaSink                    KafkaSink
        |                            |
        +------------+---------------+
                     |
                Kafka Broker
                     |
        +------------+-------------+
        |            |             |
    Raw Trades   Raw Orderbook  Operational
        |            |
        +------------+
                     |
               Apache Flink
              (Next milestone)
```

The existing JSONL capture mechanism remains available alongside Kafka publishing. This preserves historical source data for replay, regression testing, and future recovery workflows.

## Producer Environment

The Python ingestion layer uses confluent-kafka, backed by librdkafka.

| Component | Version |
|---|---|
| Python | 3.14.2 |
| confluent-kafka | 2.16.2 |
| librdkafka | 2.16.0 |
| Apache Kafka | 3.9.1 |

The Kafka external advertised listener was changed from localhost to 127.0.0.1 to eliminate observed IPv6 connection failures.

The existing broker identity and topic configuration were preserved.

## Producer Configuration

The initial producer configuration prioritizes acknowledged delivery, retry safety, bounded buffering, and compatibility with large order book snapshots.

| Configuration | Value |
|---|---|
| Acknowledgments | all |
| Idempotence | Enabled |
| Partitioner | murmur2_random |
| Maximum in-flight requests | 5 |
| Maximum message size configuration | 16 MiB |
| Compression | LZ4 |
| Linger | 5 ms |
| Batch size | 128 KiB |
| Maximum buffered messages | 100,000 |
| Maximum buffered bytes | 128 MiB |
| Delivery timeout | 120 seconds |
| Statistics interval | 10 seconds |
| Automatic topic creation | Disabled |

These values represent a functional baseline rather than an optimized production configuration.

Because the local broker uses a replication factor of one, acknowledged delivery does not establish protection against broker or disk loss.

## Reusable KafkaSink

A shared KafkaSink component was implemented to encapsulate producer behavior.

Responsibilities include:

- JSON serialization.
- Keyed asynchronous publishing.
- Delivery callback processing.
- Bounded queue-full handling.
- Independent callback polling.
- Graceful shutdown and flushing.
- Per-topic delivery accounting.
- Producer latency and native statistics collection.

A 300-message integration test established the distinction between successful enqueue operations and acknowledged Kafka deliveries.

All 300 messages were successfully delivered following producer flushing.

## Message Routing

The MessageRouter separates source-specific interpretation from Kafka transport.

| Source | Message type | Destination |
|---|---|---|
| Exchange | match, ticker, last_match | market.raw.trades |
| Advanced Trade | Level 2 snapshot, update | market.raw.orderbook |
| Both | Heartbeats, subscriptions, errors | market.operational |
| Both | Unsupported or invalid routing structures | market.dlq |

Market messages are keyed by product ID. Operational messages are keyed by source.

Each routed message includes a versioned envelope:

```json
{
  "schema_version": 1,
  "source": "coinbase_exchange",
  "ingested_at": "<UTC timestamp>",
  "payload": {}
}
```

The original source payload remains intact.

Advanced Trade market envelopes containing multiple product IDs are explicitly rejected by the current routing policy rather than silently split or assigned an ambiguous partition key.

## Historical Regression Validation

Previously captured source data was reused to validate the routing implementation.

| Dataset | Messages | Market | Operational | DLQ |
|---|---:|---:|---:|---:|
| Exchange | 57,611 | 39,610 | 18,001 | 0 |
| Advanced Trade | 102,906 | 102,005 | 901 | 0 |
| Total | 160,517 | 141,615 | 18,902 | 0 |

No payload, timestamp, or source mismatches were reported.

The resulting partition distributions matched the partitioning model established during Day 03.

This established historical captures as reusable regression infrastructure.

## Producer Observability

The KafkaSink was extended to expose application-level delivery metrics and native librdkafka statistics.

A controlled producer experiment published 7,000 synthetic records, consisting of a 1,000-message warmup phase and a 6,000-message measurement phase.

All messages were acknowledged.

During the 30-second measurement phase, the producer maintained the configured rate of 200 messages per second with no reported delivery failures or queue-full events.

Cold-start behavior was measurably different from steady-state behavior, demonstrating the importance of distinguishing initialization from sustained operation.

Detailed measurements are retained in the benchmark documentation. They are not treated as end-to-end pipeline performance results.

## Live Coinbase Exchange Integration

The Exchange connector was extended to optionally publish incoming messages to Kafka while preserving local file capture.

A shared ingestion timestamp is now generated once per received message and passed to both FileSink and MessageRouter.

A 30-second live capture produced the following results:

| Metric | Result |
|---|---:|
| Products | 20 |
| Messages received | 2,587 |
| Messages acknowledged | 2,587 |
| Market records | 2,006 |
| Operational records | 581 |
| Actual match events | 983 |
| Delivery failures | 0 |
| Outstanding deliveries | 0 |

An independent Kafka consumer retrieved three readable market records with the expected source envelope and product keys.

## Live Coinbase Advanced Trade Integration

The Advanced Trade connector was integrated using the same MessageRouter and KafkaSink components.

An additional initialization check verifies that every requested Level 2 product receives at least one snapshot.

| Metric | Result |
|---|---:|
| Products initialized | 20 |
| Messages received | 4,168 |
| Messages acknowledged | 4,168 |
| Order book records | 4,137 |
| Operational records | 31 |
| Snapshot events | 20 |
| Snapshot price levels | 164,705 |
| Incremental price-level updates | 27,770 |
| Largest source message | 4,170,147 bytes |
| Delivery failures | 0 |

The independent consumer retrieved readable snapshots and incremental updates. However, their timestamps indicate that they originated from an earlier retained session.

Consequently, this establishes consumer readability but not independent reconciliation of the latest capture.

## Concurrent Live Smoke Test

Both source connectors were executed concurrently against the same Kafka broker using 30-second capture configurations.

| Metric | Exchange | Advanced | Combined |
|---|---:|---:|---:|
| Messages received | 1,435 | 3,478 | 4,913 |
| Messages acknowledged | 1,435 | 3,478 | 4,913 |
| Market records | 854 | 3,447 | 4,301 |
| Operational records | 581 | 31 | 612 |
| Serialized payload bytes | 526,350 | 20,963,250 | 21,489,600 |
| Failed | 0 | 0 | 0 |
| Rejected | 0 | 0 | 0 |
| Pending | 0 | 0 | 0 |

The Advanced Trade connector initialized all 20 products, receiving 165,039 snapshot price levels and 20,322 incremental price-level updates.

Both connectors completed successfully.

The concurrent smoke test establishes a functional baseline for heterogeneous live ingestion through shared Kafka infrastructure.

## Known Limitations

The following issues remain open:

- Automatic WebSocket reconnection and recovery.
- Source sequence continuity validation.
- Exhaustive consumer-side delivery reconciliation.
- Potential duplicate trade records from overlapping source subscriptions.
- Session-specific consumer validation.
- Non-atomic local file capture and Kafka publishing.
- Shutdown duration included in source profiling measurements.
- Post-integration file-only compatibility not independently demonstrated.
- Sustained throughput, saturation, and fault-tolerance testing.

These limitations do not prevent downstream stream processing development.

## Engineering Methodology Adjustment

During Day 04, the development process began to drift toward detailed component-level performance investigation before the complete pipeline existed.

This prompted a deliberate change in engineering methodology.

Future development will establish a minimal, functional baseline for each pipeline segment before undertaking extensive optimization or outlier investigation.

Unit tests, integration tests, and instrumentation remain essential. However, exploratory experiments will be prioritized according to their consequences for the complete system.

The decision is documented in MP-ADR-004.

## Conclusion

Day 04 established a working live ingestion layer supporting two independent Coinbase data sources, reusable message routing, acknowledged Kafka publishing, large order book snapshots, and concurrent producer execution.

The ingestion layer is functionally ready for downstream processing.

The next milestone is Apache Flink integration, beginning with a minimal Kafka consumer and a meaningful streaming market metric.

## Related Documentation

- [Day 04 — Step-by-Step Implementation Guide]({{ '/recipes/day-04-kafka-producer-integration/' | relative_url }})
- [Day 04 — Engineering Findings and Producer Observability]({{ '/benchmarks/day-04-producer-observability/' | relative_url }})
- [MP-ADR-004 — Baseline-First Development]({{ '/decisions/004-baseline-first-development/' | relative_url }})
