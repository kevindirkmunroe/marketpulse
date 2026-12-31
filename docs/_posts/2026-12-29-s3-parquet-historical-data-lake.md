---
layout: post
title: "Day 10 — AWS S3, Parquet and the Bronze Data Lake"
categories: [devlog]
permalink: /devlog/2026/12/29/s3-parquet-historical-data-lake.html
tags: [data-lake, aws, s3, parquet, pyarrow, archival, kafka, idempotency, testing]
excerpt: "Building an independently verified historical Bronze data lake, preserving 160,517 source messages in Parquet with 82.96% less storage, validating S3 round-trip integrity and optimizing idempotent uploads. Continuous archival is designed for a later production-grade implementation."
---

## Objective

MarketPulse now captures, validates, transports, aggregates and visualizes market data. Day 10 adds a different capability: preserving the original observations independently of the short-lived streaming log and the analytical database. The historical archive will support future research, replay, backtesting and derived feature datasets.

The work began on December 29, 2026 (Pacific time) and continued into the following session. The milestone is historical archival, not an always-running Kafka-to-S3 sink. In keeping with the roadmap, failure testing is part of the implementation rather than a separate phase that displaces the planned features.

![Current pipeline and the independent historical archive; continuous archival is dashed and deferred.]({{ '/assets/images/day-10/architecture.svg' | relative_url }})

*Figure 1. Historical storage complements the Day 08 analytical path; it does not take over Flink's responsibilities.*

## 1. Start with real historical data

The local raw directories occupied approximately 61 MiB (Exchange) and 303 MiB (Advanced) according to `du -sh`, including files other than the selected captures. Two older Advanced captures were empty. We selected two substantial completed historical captures rather than attempt to archive everything immediately.

| Selected capture (UTC date) | Source messages | JSONL bytes |
|---|---:|---:|
| Exchange, December 11 | 57,611 | 20,840,900 |
| Advanced Level 2, December 12 | 102,906 | 116,305,691 |
| **Total** | **160,517** | **137,146,591** |

The files contain `ingested_at` and `payload`, not the later Kafka envelope. The first Exchange record is a `last_match` with no channel field; the first Advanced record is an `l2_data` snapshot with 3,116 ATOM-USD price levels. This is expected: Exchange describes messages with a top-level type, whereas Advanced uses a channel and nested events. A historical archive preserves both forms, including operational and initialization messages. It does not count a `last_match` as a new execution.

## 2. Choose a source-independent Bronze representation

We use PyArrow 27.0.0 and Boto3 1.45.10 in the existing Python 3.14.2 environment. No pandas dependency was required. A ten-column Arrow schema represents both historical source families and later Kafka records. The original decoded payload is stored as JSON rather than forcing a universal flattened market schema. UTC ingestion time remains a typed timestamp; source and provenance are explicit.

![Two heterogeneous source shapes map into one storage schema.]({{ '/assets/images/day-10/source-independent-schema.svg' | relative_url }})

The source contract version and storage schema version are different concepts. Historical captures predate the Day 09 versioned envelope, so their source contract version is null rather than fabricated. Kafka coordinates are also null in historical files; capture filename and line identify the original records. A future Kafka-derived row has the opposite provenance. The storage schema metadata records version 1 in either case.

![Bronze preserves evidence, while future Silver and Gold provide typed and analytical views.]({{ '/assets/images/day-10/medallion-layers.svg' | relative_url }})

Bronze is not a claim that every prior historical payload passes the current contract. It preserves decoded source observations, not the byte-for-byte original WebSocket or JSONL serialization. Silver normalization and Gold datasets remain future work.

## 3. Build local Parquet files and measure the result

The writer accumulates rows within two thresholds: a 1,000-row target and a 16 MiB serialized payload target. A single oversized message must be handled separately. It validates each Arrow table, writes to a temporary file, closes the Parquet footer and publishes without overwriting an existing file. The thresholds bound the accumulated payload, not total process memory. Power-loss durability and process-crash cleanup have not been demonstrated.

![Local Parquet creation and the no-overwrite publication boundary.]({{ '/assets/images/day-10/parquet-writer.svg' | relative_url }})

A ten-record smoke test used a three-row threshold and produced four batches; schema, payload and row counts survived readback. The full historical conversion used Snappy compression and source/date partitions.

| Metric | Exchange | Advanced |
|---|---:|---:|
| Source rows | 57,611 | 102,906 |
| Parquet bytes | 4,720,772 | 18,650,251 |
| Row groups | 58 | 104 |
| Conversion time | 0.994 s | 3.695 s |
| Rows/s (reported) | 57,982.89 | 27,852.08 |
| Size reduction | 77.35% | 83.96% |

![Measured archive sizes before and after conversion.]({{ '/assets/images/day-10/compression.svg' | relative_url }})

Combined storage fell from 130.79 MiB to 22.29 MiB, a 5.87:1 size ratio or **82.96% reduction**. The result includes the effect of compact JSON representation, column encoding and compression; it is not an isolated Snappy codec benchmark.

![Different conversion rates and maximum buffered payload bytes.]({{ '/assets/images/day-10/batch-throughput.svg' | relative_url }})

Advanced's maximum observed buffered payload was 16,254,699 bytes, close to the configured 16 MiB target. Exchange reached only 336,803 bytes. Advanced took 104 row groups rather than the 103 implied by a row-only maximum. Nested snapshots make message count an incomplete workload measure.

## 4. Independently verify local integrity

A separate reconciliation command reads original JSONL lines and Parquet rows, compares ten fields per row, and checks schema metadata and order. Crucially, it does not generate expected rows by calling the same historical mapping helper that produced the archive: that would allow a shared bug to pass both sides of the comparison.

![Independent reconciliation of raw lines with stored records.]({{ '/assets/images/day-10/independent-reconciliation.svg' | relative_url }})

All 160,517 rows and 1,605,170 field checks passed, with zero mismatches across both captures. The recorded schema and order checks passed. These are checks of stored field values and decoded JSON, not proof of source completeness or identical raw bytes.

## 5. Establish private S3 storage and recover the data

A dedicated experimental bucket was created in `us-west-1`; existing projects' buckets were not repurposed. Verified settings: all four public-access blocks enabled, bucket-owner-enforced ownership, default AES256 server-side encryption, and no enabled versioning reported. The lifecycle configuration expires objects under `bronze/` after 30 days and aborts incomplete multipart uploads after one day. This is an experimental retention policy, not proof of long-term preservation or a hard cost ceiling.

The installed AWS CLI did not support the conditional-write option we wanted. Boto3's operation model did support `IfNoneMatch` and `ChecksumSHA256`, so the archive uploader uses the SDK directly.

The two historical Parquet objects were uploaded with conditional creation, checksums and encryption. A subsequent download to a separate readback directory reproduced the original local SHA-256 hashes. Independent reconciliation of the downloaded files against the original JSONL again passed all 160,517 rows and 1,605,170 field checks.

![Local and cloud archive layers with a verified download and independent reconciliation.]({{ '/assets/images/day-10/cloud-roundtrip.svg' | relative_url }})

Cloud inventory showed two objects totaling 23,371,023 bytes before the isolated experimental object was created and cleaned up.

## 6. Failure testing improves the design

The first uploader attempted a conditional PUT and, on an existing key, verified the stored checksum, size and encryption. Retrying the same two files returned `already_exists` without creating additional objects. A modified file of exactly the same size (one flipped byte) was rejected because its SHA-256 differed; the original object was preserved.

But retrying the two unchanged objects took 9.360 seconds, almost as long as their original upload (9.752 seconds). A question during the session suggested checking the stored checksum first. This is a useful performance improvement because retries should not require resubmitting an already durable payload.

![HEAD-first verification with a conditional PUT only if the object is absent.]({{ '/assets/images/day-10/head-first.svg' | relative_url }})

The revised implementation performs HEAD with checksum retrieval. If metadata agrees, it returns success immediately; if it conflicts, it rejects. Only a confirmed absence permits a conditional PUT, preserving protection against another writer creating the same key between HEAD and PUT. A conditional-write conflict is followed by verification; unrelated errors are surfaced, not treated as evidence of absence.

![Observed identical-retry and conflicting-content timings before and after optimization.]({{ '/assets/images/day-10/retry-optimization.svg' | relative_url }})

The two-file retry fell from 9.360 s to 0.201 s (46.57× faster, 97.85% shorter). There were two HEAD requests, zero application PUT attempts and zero submitted duplicate payload bytes. The same-size conflict was rejected in 0.157 s instead of 3.358 s. These are single observed timing comparisons, not measured wire bytes or a load benchmark.

A new isolated 778-byte test object verified the new-object path (two HEADs, one PUT), retry path (one HEAD, zero PUT), and cleanup. The 18 new S3 sink unit tests covered upload, retry, metadata conflict, mocked conditional-create races, failure responses and invalid local input. The full Python suite reached **116 passing tests**. Live cloud checks and simulated failure tests complement one another; real network interruption and live concurrent ownership were not exercised.

## 7. Discover why Kafka is not the long-term archive

After bringing up Kafka alone, we found the earliest and latest offsets equal for every partition of the three normal topics. All 13 observed partition ranges were empty, despite nonzero logical end offsets. The broker reported 24-hour log retention, consistent with older data disappearing; the exact cause of each removal was not independently established, and topic-level overrides were not verified here. No consumer groups were listed. The broker's reported seven-day consumer-offset retention is a separate setting and does not establish why group metadata was absent.

![An offset can continue increasing after retained segments are deleted.]({{ '/assets/images/day-10/kafka-retention.svg' | relative_url }})

This is precisely why the independent data lake matters. Kafka provides a finite replay horizon; a separately retained verified archive can outlive it if its own lifecycle allows. Neither the archive nor Kafka can restore an observation never preserved.

The archival consumer metadata probe confirmed connectivity and the expected six trade, six order-book and one operational partitions. A synthetic Kafka record successfully mapped to the same ten-column Bronze schema with topic, partition, offset and binary key preserved. No real consumer poll, processing, offset commit, or live-to-S3 archive test took place.

## 8. The intermediate proposal — deliberately deferred

We considered a finite, bounded archival consumer to demonstrate one controlled offset range: capture the start/end offsets, read that range, build and verify Parquet, then commit the next offset. With a fixed range, retrying a deterministic object key could resolve duplicates.

![The proposed bounded design and its overlapping-range problem after a restart.]({{ '/assets/images/day-10/bounded-archive-proposal.svg' | relative_url }})

The problem is that a production restart may select a different end boundary. If a file successfully reached S3 but the process died before recording progress, a restarted consumer might archive a larger range containing the same records under a different key. S3 object idempotency protects identical *keys*, not arbitrary overlapping Kafka ranges. A bounded demonstration without durable range recovery and assignment handling could therefore teach the wrong guarantee.

We elected not to implement the intermediate consumer simply to tick a milestone box. The existing schema, adapters, local writer, verifier and S3 sink are reusable foundations.

## 9. Preview — production continuous archival

![Proposed partition-aware archival service: durable intent, bounded local spool, verified S3 objects, manifest publication, then offset progress.]({{ '/assets/images/day-10/continuous-archive-preview.svg' | relative_url }})

The future independent consumer should own its own consumer group, bound batch rows/bytes/age, and establish a durable range identity before writing. A partition-aware manifest or equivalent progress store should record exact ranges and object identities; readers should discover completed manifests rather than partially uploaded sets. Each Kafka offset advances only after the corresponding contiguous range is durably verified and published.

On restart or rebalance, recover the existing range intent instead of inventing new boundaries. A stale owner must be fenced from advancing authoritative progress. Explicitly detect retention gaps; retry transient storage failures with bounded backoff; stop or alert on conflicting objects and unrecoverable gaps. Handle large snapshots, multi-file partition/date splits, backpressure, local spool cleanup, and schema evolution. The future design must make its failure guarantees measurable, not imply an atomic transaction across Kafka and S3.

This is a design direction, not an implemented or tested continuous archival solution. It remains to be refined with recovery and fault injection.

## Outcome

| Acceptance criterion | Result |
|---|---|
| Shared Bronze schema and both historical mappings | Pass |
| Selected historical captures converted and independently reconciled | Pass: 160,517 rows |
| Private experimental S3 storage configured | Pass (verified configuration) |
| S3 upload and separate download integrity | Pass: checksums and decoded data |
| Retry and same-size conflict behavior | Pass |
| New-object regression and mocked failure cases | Pass; 116 total unit tests at that point |
| Kafka connectivity and synthetic provenance mapping | Pass |
| Continuous archival with recovery and offset commits | **Deferred; not implemented** |

Day 10 adds verified historical data lake storage to MarketPulse. It does not claim continuous archival, indefinite retention, production availability, or exactly-once delivery. Day 11 proceeds with the planned Flink fault-tolerance work; the next milestones remain historical analytics, explainable statistical anomaly detection, stateful Level 2 reconstruction, and liquidity/market-risk use cases. Failure testing continues alongside each feature.

- [🎬 Day 10 — Preserve the Evidence; Solve the Right Failure Problem]({{ '/color-journal/day-10/' | relative_url }})

## Further reading

- [Day 10 reproducibility recipe]({{ '/recipes/day-10-s3-parquet-historical-data-lake/' | relative_url }})
- [Day 10 engineering findings and benchmarks]({{ '/benchmarks/day-10-s3-parquet-historical-data-lake/' | relative_url }})
- [ADR-010 — Independent Bronze archival]({{ '/decisions/010-independent-bronze-archival/' | relative_url }})
- [Director’s Commentary]({{ '/color-journal/day-10/' | relative_url }})
- Previous: [Day 09 — Data Contracts, Validation and Failure Isolation]({{ '/devlog/2026/12/28/data-contracts-and-validation.html' | relative_url }})
