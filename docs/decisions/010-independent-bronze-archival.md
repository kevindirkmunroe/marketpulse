---
layout: page
title: "ADR-010 — Independent Bronze Archival"
permalink: /decisions/010-independent-bronze-archival/
---

**Status:** Accepted for historical archival; continuous consumer implementation deferred.  
**Date:** Day 10, December 29–30, 2026 (Pacific time)

## Context

Kafka retains records for a limited period and ClickHouse stores analytical aggregates rather than every source observation. Replaying historical raw data, researching anomalies, or rebuilding a derived dataset requires a separate persistence layer. Existing raw captures are heterogeneous: Exchange messages use type fields and Advanced order-book messages contain nested arrays of price levels. Day 09 introduced versioned contracts at the Kafka publication boundary, but older local archives lack those envelope fields.

## Decision

- Establish an independent Bronze data lake using Python, PyArrow and AWS S3. Do not couple archival success to the analytical Flink job or ClickHouse.
- Store a common ten-column representation with typed UTC ingestion time, source, decoded payload JSON, nullable contract version and explicit Kafka or historical-file provenance. Version the storage schema separately from the source contract. Keep original local JSONL as evidence.
- Use Snappy Parquet organized by source and UTC ingestion date, one file per historical capture. Bound batches by row count and payload bytes. Close the footer before no-overwrite publication; reconcile using a reader independent of the mapper.
- Use a dedicated private experimental S3 bucket with encryption and a 30-day Bronze lifecycle. Verify full-object SHA-256, size and server-side encryption. Download and reconcile both historical files.
- Use HEAD-first verification to avoid resubmitting identical objects, while retaining conditional PUT when absent. Fail closed for content conflicts or unexpected metadata errors. Do not interpret denied access as proof of absence.
- Defer the proposed bounded Kafka archival implementation and design the production continuous service as one coherent correctness problem.

![Independent persistence paths.]({{ '/assets/images/day-10/architecture.svg' | relative_url }})

## Alternatives

| Alternative | Trade-off |
|---|---|
| Depend exclusively on Kafka retention | Limited replay horizon; log retention does not provide an archive |
| Store every raw payload in ClickHouse | Couples historical preservation to the serving database and its retention; analytical tables need different storage semantics |
| Store JSONL verbatim in S3 | Preserves serialized bytes, straightforward restoration; less efficient for projection and archival storage; can be a complementary future raw tier |
| Normalize directly into typed Silver tables | Efficient analytical access, but premature normalization risks losing unexpected fields or meaning |
| Historical Bronze Parquet with separate continuous service | Chosen: common archival contract and independent recoverability, without requiring production stream progress coordination on Day 10 |
| Implement a temporary bounded Kafka consumer | Demonstrates finite reads and commit ordering, but not durable range ownership, overlapping replay prevention or reassignment recovery |
| Integrate continuous archival in Flink immediately | Supported architectural alternative to evaluate; couples deployment or state management to stream processing unless separate job; must still prove sink commit/recovery guarantees |

## Deferred intermediate design

The proposed experiment would obtain a finite offset range per partition, consume that range, write a deterministic range-named object (or set of files), verify S3 and commit the next offset. The key example is an inclusive-start/exclusive-end range `[18498,18998)`. An isolated bounded run could establish a useful baseline, but is not a sufficient production progress protocol: if a crash precedes the offset commit and the next run selects `[18498,19198)`, it can create a second key overlapping the first by 500 positions.

![Deferred bounded consumer and overlapping retry range.]({{ '/assets/images/day-10/bounded-archive-proposal.svg' | relative_url }})

No code for the bounded consumer, range manifest, or offset commit was demonstrated. The user preferred to return to the issue with a production-ready implementation rather than add an expendable service.

## Production direction (preview)

A possible implementation uses a dedicated consumer group, explicit partition ownership, a durable range-intent/manifest store, a bounded on-disk spool and conditional object creation. Identity should include the source Kafka cluster/topic incarnation, partition, exact offset interval, storage schema version and deterministic output mapping (including date/source splits). A range may contain fewer actual records than its offset span; the range protocol records verified progress and detects unrecoverable retention gaps. It must not equate offset difference with message count outside controlled experiments.

1. Establish and persist the exact range intent, with an ownership epoch/fencing mechanism.
2. Consume and materialize its records, bounding rows, bytes and elapsed batch age. Continue polling/heartbeating and handle pause/resume without unbounded buffering.
3. Close files and upload conditionally. Verify their metadata and checksums. If a previous attempt uploaded the files, reconcile with the durable intent rather than silently replace them.
4. Publish the completed manifest only once every expected file is verified; readers use completed manifests as acceptance boundary. Advance Kafka's committed next offset only across contiguous completed work for the currently assigned partition.
5. Recover in-progress intents after crash or reassignment. Compare authoritative progress, manifests and Kafka availability. Retain local evidence until safe to clean up. Reject or alert on conflicts, missing records due to retention, unrecognized source versions or invalid ownership.

![Continuous architectural preview.]({{ '/assets/images/day-10/continuous-archive-preview.svg' | relative_url }})

This is a proposal, not a commitment to a particular manifest database, table format, orchestration system or consumer runtime. A robust protocol must distinguish byte-identical object retries from logical content identity across writer upgrades. S3 lifecycle deletion must be coordinated with manifest retention and downstream expectations. No exactly-once Kafka/S3 transaction is assumed.

## Validation gates for implementation

| Fault injection | Required outcome |
|---|---|
| Crash before upload | Incomplete local work is recoverable or safely discarded; no progress commit |
| Crash after upload, before manifest publication | Recover intended range, verify existing files; no overlapping logical archive |
| Crash after manifest publication, before Kafka commit | Resume same range and commit contiguous verified progress without duplicate logical publication |
| Rebalance while uploading | Stale owner cannot advance authoritative progress; current owner can recover |
| Object conflict, 403, transient S3 5xx / lost response | Conflict/permission failure visible; bounded retry/reconciliation for ambiguous delivery, no premature commit |
| Kafka offsets expired before recovery | Gap detected and alerted; no silent reset to latest |
| Oversized snapshot or slow S3 | Bounded resources, backpressure, visible lag; no silently dropped records |
| Storage schema or writer change | Explicit compatibility and content-identity handling |
| Clean shutdown, unclean kill, restart | Verified progress and retained evidence; local spool cleanup tested |

## Consequences

The historical data lake is immediately useful for reproducible analytics while Docker services are stopped. It does not automatically ingest new Kafka messages; the experimental 30-day policy deliberately limits cloud retention. The continuous service remains a planned feature. Day 10's local and cloud readbacks passed 160,517 rows each; checksum optimization and failure testing are documented in the [engineering findings]({{ '/benchmarks/day-10-s3-parquet-historical-data-lake/' | relative_url }}). See the [Day 10 recipe]({{ '/recipes/day-10-s3-parquet-historical-data-lake/' | relative_url }}) for reproducibility.
