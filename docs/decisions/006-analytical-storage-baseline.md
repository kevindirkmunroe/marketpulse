---
layout: page
title: "ADR-006 — Analytical Storage Baseline"
permalink: /decisions/006-analytical-storage-baseline/
---

**Status:** Accepted for the local happy-path MVP  
**Date:** 2026-12-21

## Context

Day 05 proved that the Kafka-to-Flink job can transform raw Exchange envelopes into per-product ten-second trade counts. Console output demonstrated the transformation, but did not establish a persistent query surface. Day 06 needs a thin, complete path from live input to queryable storage.

Earlier work already preserved raw source captures, separated operational and market messages, and established a product-keyed Kafka topology. The new storage layer should not replace those capabilities or prematurely impose an exactly-once architecture.

## Decision

Use ClickHouse 25.8 (observed build 25.8.33.6) as the first local analytical database. Deploy it on the existing Docker network with a named data volume and a 1.5 GiB container limit. Bind ports 8123 and 9000 to host loopback. Supply credentials through runtime environment variables, never source code or journal output.

Use one MergeTree table for the window results, ordered by `(product_id, window_start)`:

- product identifier stored as LowCardinality(String)
- UTC millisecond start and end timestamps
- non-negative UInt64 count

Use the existing Java 17 Flink job and a direct Sink V2 writer via HTTP. Produce one synchronous INSERT per nonempty aggregate row, keep the existing console sink, and make write errors visible rather than silently dropping them. No additional connector dependency is required. Continue with the Day 05 processing-time windows and parallelism of one.

## Alternatives considered

| Alternative | Reason deferred |
|---|---|
| JDBC or a dedicated ClickHouse connector | Another dependency and compatibility surface; HTTP suffices for the first vertical slice. |
| Flink -> derived Kafka topic -> ClickHouse | Provides a durable intermediate boundary and replay options, but adds another segment before the first SQL query use case is established. |
| Batched or asynchronous writing | Likely useful under larger workloads; current test has not shown a bottleneck. |
| Event-time windows, checkpointed sink and deduplication strategy | Important for stronger correctness and recovery semantics, but require explicit requirements and validation beyond the baseline. |

## Consequences

- Analytical queries can read stored aggregates independently of the live capture.
- Existing Kafka raw topics and file archives remain useful for replay and future transformations.
- Plain MergeTree does not enforce uniqueness. Restart, retry or replay can produce duplicate rows; an HTTP timeout can be ambiguous about whether the server applied the insert.
- Small synchronous INSERTs may create excessive parts and backpressure as load increases. Monitor part counts, latency, lag and failed writes when real workloads justify it.
- A single database container and a local volume do not provide high availability or backup. Internal HTTP is plaintext and appropriate only to this local isolated setup.
- Storage size is limited by the Docker disk, not the configured container memory limit; queries, caches, merges and insert processing still have memory requirements.
- The version tag identifies a release series rather than an immutable image digest.

## Evidence and revisit criteria

The isolated 30-second live test reconciled 338 matches into 38 Flink results and the same 38 ClickHouse rows, with no duplicate product/window keys found. The dataset totals and checksum were unchanged after a controlled idle database restart. This is sufficient for the baseline, not evidence of exactly-once delivery, sustained throughput or recovery during active inserts.

Revisit when the complete happy path exposes a concrete need: excessive insert part creation, consumer lag, incorrect time alignment, repeated or missing results after failures, increasing retention demand, or a user-facing freshness target.

[Day 06 journal]({{ '/devlog/2026/12/21/analytical-storage.html' | relative_url }}) · [Evidence]({{ '/benchmarks/day-06-analytical-storage/' | relative_url }})
