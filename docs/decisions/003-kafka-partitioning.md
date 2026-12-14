---
layout: page
title: "ADR-003 — Kafka Partitioning Strategy"
permalink: /decisions/003-kafka-partitioning/
---

**Status:** Proposed MVP decision, implemented topic counts; producer integration pending.  
**Date:** 2026-12-13

## Context

Exchange trades are transactional; Advanced Level 2 updates mutate per-product state. Ordering is essential for applying absolute quantities and snapshot replacement correctly. The same key must route consistently within each topic. Offline simulations show uneven hash distribution and source-dependent scaling. See [benchmark report]({{ '/benchmarks/day-03-partitioning/' | relative_url }}).

## Decision

Use six partitions each for `market.raw.trades` and `market.raw.orderbook`, keyed by UTF-8 `product_id`, with Kafka-compatible Murmur2 positive hash modulo partition count. Operational and DLQ topics each use one partition. Development replication factor is one. Preserve source envelopes and provenance; validate exactly one product in each market order book envelope and explicitly handle exceptions rather than silently dropping or splitting them. No multi-product envelopes appeared in the tested capture, but this is not a protocol guarantee.

## Alternatives

Three partitions reduce idle partitions but increase maximum observed workload. Twelve reduce maximum workload further, particularly for Level 2, but increase partition overhead and do not solve an individual hot key. Custom workload-aware assignment could isolate BTC and ETH; defer until measured need. Key salting can support decomposable trade aggregations but breaks simple product ordering and is not appropriate for order book reconstruction without a different correctness design.

## Consequences

Kafka guarantees append order within a partition, not source completeness, event-time ordering or cross-topic ordering. Flink must key state by product and validate source sequencing and recovery. Increasing topic partition count can remap keys while historical records remain in old partitions; use a controlled migration rather than an unplanned resize. Monitor per-partition bytes, records, lag, downstream updates, backpressure and latency. Revisit after live/replay load testing. Six partitions are a pragmatic starting point, not a measured optimum.

[Engineering journal]({{ '/devlog/2026/12/13/kafka-infrastructure.html' | relative_url }})
