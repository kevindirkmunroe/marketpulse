---
layout: post
title: "Day 06 — From Stream Processing to Persistent Intelligence"
categories: [devlog]
permalink: /devlog/2026/12/21/analytical-storage.html
tags: [clickhouse, flink, kafka, analytics, data-quality, persistence]
excerpt: "Connecting Flink's ten-second trade-count windows to ClickHouse, reconciling live Coinbase trades across ingestion, processing and storage, and verifying that the analytical dataset survives a database restart."
---

## Objective

Complete MarketPulse's first working vertical slice: live market data enters the pipeline, is transported by Kafka, transformed by Flink, and becomes durable, queryable analytical data in ClickHouse. Keep the baseline intentionally simple. Establish correct functionality across the whole path before optimizing any individual stage.

## Architecture

![MarketPulse Day 06 pipeline: Coinbase Exchange through Python, Kafka and Flink to ClickHouse; operational and Level 2 topics remain separate.]({{ '/assets/images/day-06/pipeline-architecture.svg' | relative_url }})

*Figure 1. Implemented trade-count path and existing ingestion branches. The Level 2 branch is not yet processed by this job.*

The Python connectors continue to preserve raw JSONL captures and publish versioned envelopes. Kafka routes Exchange market records into `market.raw.trades`, with six partitions keyed by product. Operational/control messages are retained on `market.operational`. Advanced Trade Level 2 records go to `market.raw.orderbook`, not to this Flink job.

Flink reads the raw trade topic, filters to `match` events, keys by product and aggregates into ten-second **processing-time** tumbling windows. The existing console output remains as a verification branch. A new Java Sink V2 writer inserts the resulting rows into ClickHouse using its HTTP interface.

![Flink execution graph with two parallelism-one chains, a hash exchange, window aggregation, and print and ClickHouse writers.]({{ '/assets/images/day-06/flink-execution-graph.svg' | relative_url }})

*Figure 2. Logical reconstruction of the deployed execution plan. The REST plan confirmed both output branches and the hash exchange.*

## Analytical storage

ClickHouse 25.8.33.6 was deployed as a single local Docker service on the shared MarketPulse network. Host HTTP and native ports are bound to loopback. A named Docker volume mounted at `/var/lib/clickhouse` retains database files. ClickHouse's 1.5 GiB container memory limit is distinct from the capacity of its persistent disk; the database need not fit entirely in memory.

The `marketpulse.trade_counts` table uses MergeTree with this deliberately small schema:

| Column | Type |
|---|---|
| product_id | LowCardinality(String) |
| window_start | DateTime64(3, 'UTC') |
| window_end | DateTime64(3, 'UTC') |
| trade_count | UInt64 |

The sorting key is `(product_id, window_start)`. It supports per-product time-range access and does not enforce uniqueness. Each row describes one nonempty product/window combination. An initial nine-row fixture confirmed SQL aggregation and timestamp round trips before the table was cleared for the live validation.

## End-to-end verification

A 30-second Exchange capture (30.35 s measured) delivered all 1,297 source envelopes to Kafka. Of these, 716 were market records and 581 were operational/control records. Only 338 were live `match` messages eligible for counting.

![Reconciliation: 338 source match events, 338 trades in 38 Flink results, and 338 trades in 38 ClickHouse rows.]({{ '/assets/images/day-06/end-to-end-reconciliation.svg' | relative_url }})

*Figure 3. The source match count, sum of Flink window results and sum in ClickHouse agreed exactly in the isolated run.*

| Check | Observed |
|---|---:|
| Kafka deliveries / enqueued | 1,297 / 1,297 |
| Failed / rejected / pending | 0 / 0 / 0 |
| Source match messages | 338 |
| Flink output rows / sum | 38 / 338 |
| ClickHouse rows / sum | 38 / 338 |
| Distinct products / windows in ClickHouse | 16 / 4 |
| Duplicate product/window keys returned | 0 |

This verifies aggregate reconciliation in the tested run, not universal exactly-once delivery or per-event identity.

![Reduction from 1,297 source envelopes to 716 market records, 338 match events and 38 analytical rows.]({{ '/assets/images/day-06/analytical-data-reduction.svg' | relative_url }})

*Figure 4. Routing, filtering and aggregation progressively change the unit of data. Raw captures and separate Kafka topics remain available independently.*

## Querying the results

ClickHouse now answers historical questions without requiring the producer to be running or Flink to recompute the windows.

![Horizontal bar chart of trades by product, led by BTC-USD at 175, SOL-USD at 48 and ETH-USD at 34.]({{ '/assets/images/day-06/trades-by-product.svg' | relative_url }})

*Figure 5. Trade totals by product in the live validation. These are market observations, not a capacity test.*

![Trade counts by window: 9, 117, 117 and 95 over four ten-second processing-time windows.]({{ '/assets/images/day-06/trades-by-window.svg' | relative_url }})

*Figure 6. Aggregate counts by UTC window start. The capture intersected four windows because it began between aligned ten-second boundaries.*

![Illustrative capture interval intersecting four processing-time windows, with observed counts shown against each window.]({{ '/assets/images/day-06/window-alignment.svg' | relative_url }})

*Figure 7. Processing-time windows are clock-aligned, not aligned to connector startup. The capture filename timestamp is an approximate start reference, not a record-level processing timestamp.*

Only 38 product/window groups were materialized out of 80 possible combinations across 20 subscribed products and four windows. An absent row does not by itself prove zero trading; it could also mean missing or unavailable data.

## Persistence

Before and after a controlled ClickHouse restart, the table returned 38 rows, 338 trades, 16 products, four windows and the same dataset checksum, `10251626729729830885`. The Flink job remained running according to its REST overview after the restart.

![ClickHouse before and after restart, with identical dataset totals and checksum and a named volume retained.]({{ '/assets/images/day-06/storage-persistence.svg' | relative_url }})

*Figure 8. Controlled restart of the existing database container while ingestion was idle. The volume and observed dataset survived; active-write failure recovery was not tested.*

## Engineering findings

| ID | Title | Finding |
|---|---|---|
| [MP-FIND-031]({{ '/benchmarks/day-06-analytical-storage/#mp-find-031' | relative_url }}) | Analytical storage independence | Persistent capacity and working memory are separate resource concerns. |
| [MP-FIND-032]({{ '/benchmarks/day-06-analytical-storage/#mp-find-032' | relative_url }}) | Logical data versus physical storage | Compressed data size is not the same as total on-disk part size. |
| [MP-FIND-033]({{ '/benchmarks/day-06-analytical-storage/#mp-find-033' | relative_url }}) | Cross-system reconciliation | Source, Flink and ClickHouse counts matched in an isolated live run. |
| [MP-FIND-034]({{ '/benchmarks/day-06-analytical-storage/#mp-find-034' | relative_url }}) | Sparse window materialization | Only product/window groups with observed matches produced rows. |
| [MP-FIND-035]({{ '/benchmarks/day-06-analytical-storage/#mp-find-035' | relative_url }}) | Analytical serving independence | Persisted aggregates can be queried without a new capture. |
| [MP-FIND-036]({{ '/benchmarks/day-06-analytical-storage/#mp-find-036' | relative_url }}) | Progressive data reduction | Routing, filtering and aggregation serve different purposes. |
| [MP-FIND-037]({{ '/benchmarks/day-06-analytical-storage/#mp-find-037' | relative_url }}) | Analytical storage persistence | The observed dataset survived a controlled database restart. |

The [engineering findings report]({{ '/benchmarks/day-06-analytical-storage/' | relative_url }}) records the evidence, interpretation and caveats for each finding. The [implementation recipe]({{ '/recipes/day-06-analytical-storage/' | relative_url }}) records the setup, checks and deployment sequence. [ADR-006]({{ '/decisions/006-analytical-storage-baseline/' | relative_url }}) captures the baseline decision.

## Limitations and next steps

The sink uses one synchronous HTTP INSERT per output row. The baseline does not add checkpoint-coordinated writes, deduplication, batch inserts, retry guarantees, high availability, or event-time watermarks. The restart was controlled and performed with ingestion idle, so it is not an active-write or failure-recovery test. The workload is small and does not establish scalability or a production latency target.

All 24 Java unit tests passed (eight parser, six aggregate, ten writer). The live count reconciliation and database restart complete the intended happy-path validation. Retain these tests and metrics; proceed to the next serving/use-case layer before revisiting performance and resilience.

## 🎬 Director’s Commentary

### The Difference Between Processing Data and Making Data Useful

#### The mental hurdle

I had been looking at this pipeline largely as a sequence of technologies that had to talk to each other. Seeing Flink print a count was satisfying, but it was still a transient result. ClickHouse changed the nature of the question: instead of asking whether the stream processor worked, I could ask what happened in the market and get an answer from the data already stored.

The memory discussion helped me understand the separation. A database is not a giant in-memory object. Its persistent storage is more like a library, and memory is the workbench where the database assembles the answer to a particular question. The library can be much larger than the workbench, although an expensive query can still overwhelm it. That distinction matters more to me than memorizing a recommended memory allocation.

#### Key Q&A insights

**Am I only consuming match messages?**

Not quite. Kafka delivers the market-topic envelopes to Flink; the parser emits only the live match events to this particular aggregate. I need to distinguish what enters a component from what emerges from a transformation. Keeping ticker and startup messages in the raw topic does not require treating them as trades, and it preserves information that a later use case may need.

**Why not filter out heartbeats at the Kafka level?**

Because heartbeats answer a different question from trades. They tell me something about the health of ingestion rather than market activity. They already have their own topic, so the trade-count job does not have to read them. I can decide later whether retaining, consolidating or discarding them is worthwhile once I have a reason grounded in operational requirements.

**Why doesn't a database's permanent storage determine its memory allocation?**

Disk capacity determines how much data I can retain. RAM determines how much working data I can manipulate at once, along with buffering and other database work. Both constrain the system, but not in the same way. I should measure the actual workload before treating one as a fixed multiple of the other.

#### The aha rule of thumb

**Build one correct, queryable path before optimizing its parts; let a real downstream question tell me which complexity is worth introducing.**

Next: [Day 07 — From Data Processing to Financial Intelligence]({{ '/devlog/2026/12/23/market-activity-analytics.html' | relative_url }})