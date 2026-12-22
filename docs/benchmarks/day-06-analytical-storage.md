---
layout: page
title: "Day 06 — Analytical Storage: Engineering Findings"
permalink: /benchmarks/day-06-analytical-storage/
---

## Scope

Happy-path functional validation, not a load benchmark. All evidence below comes from the Day 06 terminal transcript. Local development runs on a 16 GB Intel MacBook Pro, with Kafka 3.9.1, Flink 2.1.0, Java 17 and ClickHouse 25.8.33.6. The observed live run was on December 22 UTC (December 21 local).

## Engineering findings at a glance

| ID | Title | Finding |
|---|---|---|
| [MP-FIND-031](#mp-find-031) | Analytical storage independence | Persistent data capacity is distinct from working memory. |
| [MP-FIND-032](#mp-find-032) | Logical data versus physical storage | Physical parts contain compressed data and additional structures. |
| [MP-FIND-033](#mp-find-033) | Cross-system analytical reconciliation | 338 source matches, 338 Flink counts, and 338 stored counts agree. |
| [MP-FIND-034](#mp-find-034) | Sparse window materialization | Nonempty keyed windows generate rows; empty combinations are not materialized. |
| [MP-FIND-035](#mp-find-035) | Analytical serving independence | Stored window aggregates support historical SQL queries without running a fresh capture. |
| [MP-FIND-036](#mp-find-036) | Progressive analytical data reduction | 1,297 source envelopes become 38 queryable aggregate rows while raw inputs are retained independently. |
| [MP-FIND-037](#mp-find-037) | Analytical storage persistence | Dataset counts and checksum survived an idle controlled restart. |

## MP-FIND-031 — Analytical storage independence
{: #mp-find-031}

**Finding.** Database capacity and memory allocation are separate. Persisted MergeTree parts live on disk; memory is used for query execution, insert processing, background work, caches and related overhead. The memory limit is not a database size limit.

**Evidence.** The machine had eight Docker CPUs and 10,446,544,896 bytes (~9.73 GiB) of VM memory. The Kafka data filesystem reported 59 G total, 20 G used, 37 G available. Host disk had 435 GiB available. Immediately after ClickHouse startup, `docker stats --no-stream` showed:

| Service | Memory usage | Container limit |
|---|---:|---:|
| Kafka | 851.9 MiB | 2 GiB |
| Flink JobManager | 491.5 MiB | 1.25 GiB |
| Flink TaskManager | 689.5 MiB | 1.75 GiB |
| ClickHouse | 202.3 MiB | 1.5 GiB |

Combined observed usage was approximately 2.18 GiB of container memory; this excludes other Docker VM usage. A later mount inspection showed `marketpulse-clickhouse_clickhouse-data` mounted at `/var/lib/clickhouse`. The database files were on a persistent volume, not contained in the process's memory.

**Engineering implication.** Budget persistent retention against disk and query/ingestion resources against RAM separately. The initial footprint is a startup observation, not an upper bound or a proof that large datasets fit this allocation. No memory pressure or large-query test was performed.

## MP-FIND-032 — Logical data versus physical storage
{: #mp-find-032}

**Finding.** Compressed column data is only part of the physical storage footprint. Small fixtures can have overhead that dominates their payload.

**Evidence.** The deliberately inserted fixture had nine rows, three products and 270 total trades. Querying active parts gave:

```sql
SELECT name, active, rows, bytes_on_disk, data_compressed_bytes,
       data_uncompressed_bytes, marks
FROM system.parts
WHERE database = 'marketpulse'
  AND table = 'trade_counts' AND active = 1;
```

| Part | Active | Rows | Bytes on disk | Compressed bytes | Uncompressed bytes | Marks |
|---|---:|---:|---:|---:|---:|---:|
| all_1_1_0 | 1 | 9 | 627 | 252 | 282 | 2 |

The difference between bytes on disk and compressed data bytes was 375 B. With this tiny data set the compressed-data ratio was about 1.12:1 (282/252), not a useful prediction of compression at scale.

The table's timestamp conversion also round-tripped the first three fixture window starts: 1797854400000, 1797854410000, 1797854420000 milliseconds returned to the original UTC timestamps.

**Engineering implication.** Inspect actual part size and count, not just serialized message sizes. The observed overhead includes part structures; the transcript does not attribute individual bytes to particular files. Defer batching, partitioning and compression tuning until meaningful workloads are present.

## MP-FIND-033 — Cross-system analytical reconciliation
{: #mp-find-033}

**Finding.** The first complete live pipeline preserved the intended analytical count end-to-end in the tested run.

**Evidence.** The table was emptied after fixture testing (`count() = 0`, `sum(trade_count) = 0`). The deployed Flink plan contained the parse/filter, processing-time window aggregate, console output and ClickHouse writer. The 30-second run's source summary was:

```text
data/raw/coinbase/events_20261222_062657_552565.summary.json
```

| Metric | Value |
|---|---:|
| Total events / messages | 1,297 |
| match | 338 |
| ticker | 358 |
| last_match | 20 |
| heartbeat | 580 |
| subscriptions | 1 |
| Kafka enqueued / delivered | 1,297 / 1,297 |
| Kafka failed / rejected / pending | 0 / 0 / 0 |
| market.raw.trades delivered | 716 |
| market.operational delivered | 581 |

Independent Flink console aggregation:

```text
Analytical rows: 38
Total trades: 338
```

ClickHouse query:

```sql
SELECT count() AS analytical_rows,
       uniqExact(product_id) AS distinct_products,
       uniqExact(window_start) AS distinct_windows,
       sum(trade_count) AS total_trades
FROM marketpulse.trade_counts;
```

| Analytical rows | Distinct products | Distinct windows | Total trades |
|---:|---:|---:|---:|
| 38 | 16 | 4 | 338 |

The duplicate query returned zero rows:

```sql
SELECT product_id, window_start, count() AS occurrences
FROM marketpulse.trade_counts
GROUP BY product_id, window_start
HAVING count() > 1;
```

![Three-point reconciliation across source, Flink, and database.]({{ '/assets/images/day-06/end-to-end-reconciliation.svg' | relative_url }})

**Engineering implication.** Validate boundaries with independent observations and explicit equivalence rules rather than inferring correctness from successful service startup. Aggregate count equality and absence of duplicate keys are necessary checks, but do not prove equality of individual trades or every row, universal completeness, or exactly-once delivery.

## MP-FIND-034 — Sparse window materialization
{: #mp-find-034}

**Finding.** Flink's keyed window aggregation generates a row for a product/window group when it has matching input, not a dense product-by-clock grid.

**Evidence.** Twenty products were subscribed. The output contained sixteen products and four window starts (38 rows rather than the full 20 × 4 = 80 grid).

| Window start (UTC) | Active products | Total trades |
|---|---:|---:|
| 2026-12-22 06:26:50 | 4 | 9 |
| 2026-12-22 06:27:00 | 11 | 117 |
| 2026-12-22 06:27:10 | 11 | 117 |
| 2026-12-22 06:27:20 | 12 | 95 |
| **Total** | **38 product/window rows** | **338** |

![Clock alignment of processing-time windows.]({{ '/assets/images/day-06/window-alignment.svg' | relative_url }})

A roughly 30-second capture can intersect four ten-second wall-clock intervals when it starts off the boundary. These windows are processing-time, not exchange-event-time.

**Engineering implication.** A chart or feature pipeline requiring a dense timeline must explicitly define missing-window semantics, including the difference between genuine inactivity and a data gap. Do not treat all missing records as zeros without checking feed health. Event-time windows remain a separate design decision.

## MP-FIND-035 — Analytical serving independence
{: #mp-find-035}

**Finding.** Once an aggregate is persisted, it becomes independently queryable. ClickHouse is serving stored historical rows, not requesting Flink to recalculate the stream for each SQL query.

**Evidence.** After the capture finished, queries for product totals, mean count per materialized window and market-wide activity per time interval read the same 38-row table. Product-level query:

```sql
SELECT product_id, count() AS total_windows,
       sum(trade_count) AS total_trades,
       round(avg(trade_count), 2) AS avg_trades_per_window
FROM marketpulse.trade_counts
GROUP BY product_id
ORDER BY total_trades DESC;
```

| Product | Materialized windows | Total trades | Mean per materialized window |
|---|---:|---:|---:|
| BTC-USD | 4 | 175 | 43.75 |
| SOL-USD | 3 | 48 | 16.00 |
| ETH-USD | 3 | 34 | 11.33 |
| LTC-USD | 3 | 21 | 7.00 |
| XRP-USD | 3 | 19 | 6.33 |
| ADA-USD | 1 | 11 | 11.00 |
| BCH-USD | 3 | 5 | 1.67 |
| NEAR-USD | 2 | 5 | 2.50 |
| AAVE-USD | 3 | 4 | 1.33 |
| AVAX-USD | 2 | 4 | 2.00 |
| DOGE-USD | 4 | 4 | 1.00 |
| LINK-USD | 2 | 3 | 1.50 |
| HBAR-USD | 2 | 2 | 1.00 |
| SUI-USD | 1 | 1 | 1.00 |
| UNI-USD | 1 | 1 | 1.00 |
| FIL-USD | 1 | 1 | 1.00 |

![Measured trades by product.]({{ '/assets/images/day-06/trades-by-product.svg' | relative_url }})

![Measured trades by time window.]({{ '/assets/images/day-06/trades-by-window.svg' | relative_url }})

The grouped product query took 0.026 seconds; the grouped window query took 0.012 seconds on this tiny local table. These are single query observations, not latency SLAs. Flink remained running but ingestion was idle.

**Engineering implication.** Serving queries can be designed around business questions and storage schema, not Kafka consumer state. Preaggregates enable efficient repeated analysis, but are limited to the dimensions and granularity retained. Raw history still matters when the question changes.

## MP-FIND-036 — Progressive analytical data reduction
{: #mp-find-036}

**Finding.** Routing isolates different classes of data; filtering selects the records relevant to one metric; aggregation summarizes those records into serving rows. These are distinct operations, not interchangeable ways to discard data.

**Evidence.**

| Stage | Records | Meaning |
|---|---:|---|
| Capture / Kafka delivery | 1,297 | All source envelopes |
| Raw market topic | 716 | Match, ticker, last_match |
| Operational topic | 581 | Heartbeats and subscription confirmation |
| Flink parser output | 338 | Live match events only |
| Flink / ClickHouse aggregate output | 38 | Nonempty product/window groups |

![Routing, filtering, and aggregation with measured record counts.]({{ '/assets/images/day-06/analytical-data-reduction.svg' | relative_url }})

The 338-to-38 reduction is about 8.89 input match events per analytical row. Comparing all captured envelopes to aggregate rows gives a 34.13:1 record-count ratio (97.07% fewer output records). This is not a byte-compression ratio. The 581 non-market records were retained on a separate Kafka topic, not lost. The other 378 market records were not emitted by the trade parser but remained raw inputs within their retention policy.

**Engineering implication.** Different consumers can derive different products from the same raw feed. Keep the provenance and raw semantics separate from the storage-optimized analytical representation until the requirements justify retention changes.

## MP-FIND-037 — Analytical storage persistence
{: #mp-find-037}

**Finding.** The tested ClickHouse dataset survived a controlled restart of the existing container with persistent volume attached, while ingestion was idle.

**Evidence.** Before and after `docker restart marketpulse-clickhouse`, ran:

```sql
SELECT count() AS analytical_rows,
       sum(trade_count) AS total_trades,
       uniqExact(product_id) AS distinct_products,
       uniqExact(window_start) AS distinct_windows,
       groupBitXor(cityHash64(product_id, window_start, window_end, trade_count))
           AS dataset_checksum
FROM marketpulse.trade_counts;
```

| Check | Before | After |
|---|---:|---:|
| Analytical rows | 38 | 38 |
| Total trades | 338 | 338 |
| Distinct products | 16 | 16 |
| Distinct windows | 4 | 4 |
| Dataset checksum | 10251626729729830885 | 10251626729729830885 |

`docker inspect` confirmed the named volume existed at `/var/lib/clickhouse`; HTTP `/ping` returned `Ok.` after restart. Flink REST overview reported one running job, zero failed jobs and one available slot out of two.

![Before and after database restart with matching counts and checksum.]({{ '/assets/images/day-06/storage-persistence.svg' | relative_url }})

**Engineering implication.** This is evidence of retained data across the tested restart. The XOR of row hashes is order-independent and an additional consistency signal, not cryptographic proof: collisions and cancelling duplicate hashes are possible. The test does not establish active-write recovery, recovery after container replacement, disk failure, backup restoration, or exactly-once semantics.

## Supporting observations

| Metric | Live validation |
|---|---:|
| Capture duration | 30.35 s |
| Source payload bytes | 321,419 |
| Serialized Kafka value bytes reported by producer | 462,792 |
| Producer MPS | 42.74 |
| Average producer delivery latency | 37.365 ms |
| p50 / p95 / p99 | 23.737 / 59.968 / 332.25 ms |
| Max delivery latency | 338.281 ms |
| Pending high-water mark | 62 |
| Queue-full events / backpressure wait | 0 / 0 s |

These describe the run, not acceptable or unacceptable production latencies. They do not measure source-to-SQL end-to-end latency. No causal attribution or tuning is justified by one short run.

**Build and verification:** 24 Java unit tests passed (8 parser, 6 aggregate, 10 writer), with zero failures, errors or skips. The shaded JAR included the two ClickHouse sink classes. REST plan confirmed the new sink deployment, not merely its presence in source code.

[Day 06 journal]({{ '/devlog/2026/12/21/analytical-storage.html' | relative_url }}) · [Recipe]({{ '/recipes/day-06-analytical-storage/' | relative_url }})
