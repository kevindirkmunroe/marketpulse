---
layout: page
title: "Day 08 — Market Activity Visualization: Engineering Findings"
permalink: /benchmarks/day-08-market-activity-visualization/
---

## Scope and evidence

Local baseline: 2019 Intel MacBook Pro (16 GB host RAM), Docker VM eight CPUs / 9.73 GiB memory, Kafka 3.9.1, Flink 2.1.0 (Java 17), ClickHouse 25.8.33.6, Grafana 12.3.0, ClickHouse datasource plugin 4.26.0. Local sessions on December 25–26, 2026. These are observations from the supplied transcript, original screenshots and CSV files; no additional benchmarks were run. The five-minute live capture source summary was `data/raw/coinbase/events_20261226_212622_787777.summary.json`.

| ID | Finding |
|---|---|
| [MP-FIND-048](#mp-find-048) | Analytical Serving and Presentation Precision |
| [MP-FIND-049](#mp-find-049) | Numeric Time-Boundary Reconciliation |
| [MP-FIND-050](#mp-find-050) | Type-Safe and Empty-Safe Derived Metrics |
| [MP-FIND-051](#mp-find-051) | Temporal Market Activity and Notional |
| [MP-FIND-052](#mp-find-052) | Live Market Visualization |
| [MP-FIND-053](#mp-find-053) | Multidimensional Live Activity |
| [MP-FIND-054](#mp-find-054) | Five-Minute Count Reconciliation |
| [MP-FIND-055](#mp-find-055) | Development Memory Footprint |
| [MP-FIND-056](#mp-find-056) | Component-Specific Resource Demand |
| [MP-FIND-057](#mp-find-057) | Analytical Serving Lifecycle Independence |
| [MP-FIND-058](#mp-find-058) | Repeatable Infrastructure Lifecycle |

## MP-FIND-048 — Analytical Serving and Presentation Precision
{: #mp-find-048}

**Finding.** Grafana can query and visualize already-persisted analytical results without an active Flink job.

**Evidence.** The Grafana health endpoint returned database `ok`; datasource plugin 4.26.0 was installed. The successful data source connection used HTTP on `clickhouse:8123` after correcting a Native/HTTP handshake mismatch. The original Explore [summary export]({{ '/assets/data/day-08/historical-summary-export.csv' | relative_url }}) returned 45 rows, 411 trades, 58381 USD notional (formatted), and 18 active products. All 18 product counts in the [product export]({{ '/assets/data/day-08/historical-products-export.csv' | relative_url }}) match Day 07. Actual stored quote notional was $58,381.05002653578689 from Day 07 reconciliation. The dashboard displayed $58.38K and $142.05 average trade value.

![Historical KPI screenshot with 411 trades.]({{ '/assets/images/day-08/historical-kpis.webp' | relative_url }})

**Implication.** Query-facing credentials, protocols and presentation precision are separate from the write path. A formatted CSV is good for sharing results but cannot replace exact decimal reconciliation. The intended read-only grant was not independently verified by an attempted write.

## MP-FIND-049 — Numeric Time-Boundary Reconciliation
{: #mp-find-049}

**Finding.** A dashboard returning zero rows can reflect incorrect time-filter interpretation rather than data loss.

**Evidence.** “Last 2 days” showed 411 trades; an absolute range initially showed zero. Two CSV exports provide the actual evidence:

| Bound | Epoch seconds | UTC instant |
|---|---:|---|
| Earliest window start | 1798093540 | Dec 24 06:25:40 |
| Latest window start | 1798093570 | Dec 24 06:26:10 |
| Incorrect range start | 1798122300 | Dec 24 14:25:00 |
| Incorrect range end | 1798122420 | Dec 24 14:27:00 |

The [formatted range]({{ '/assets/data/day-08/timezone-formatted-export.csv' | relative_url }}) appeared to show 06:25–06:27; the [epoch export]({{ '/assets/data/day-08/timezone-epoch-export.csv' | relative_url }}) revealed a range shifted eight hours from the intended UTC query. Entering the Pacific equivalent (Dec 23, 22:25:30–22:26:30) gave 411 trades with both macro and explicit filter expressions.

![Timezone mismatch revealed by numerical bounds.]({{ '/assets/images/day-08/timezone-diagnostic.svg' | relative_url }})

**Implication.** Persist timestamps in UTC, label the display timezone, and inspect epochs to diagnose selection. The exact UI configuration causing the mismatch was not isolated.

## MP-FIND-050 — Type-Safe and Empty-Safe Derived Metrics
{: #mp-find-050}

**Finding.** A consumer-side ratio requires correct numeric types and a defined empty-input policy even if upstream data is correct.

**Evidence.** The initial average-trade-value expression `divideDecimal(sum(quote_volume), nullIf(sum(trade_count), 0), 18)` failed with ClickHouse code 43 because the second argument was not Decimal. Casting it to Decimal and nullifying zero still produced code 153 (division by zero) on an empty range. The defensively guarded expression uses `toDecimal128(greatest(sum(trade_count), 1), 0)` for the divisor and an outer conditional returning NULL when count is zero. The known dataset displayed $142.05 (411 trades). See the [panel recipe]({{ '/recipes/day-08-market-activity-visualization/' | relative_url }}).

**Implication.** An unknown average is not zero. Treat absent observations differently from measured zero values. The successful nonempty result is evidenced by the screenshot; a separate logged empty-range regression test was not provided.

## MP-FIND-051 — Temporal Market Activity and Notional
{: #mp-find-051}

**Finding.** An increase in trading frequency does not necessarily imply an equal increase in traded notional.

| UTC window start | Trades | USD notional | Average USD trade |
|---|---:|---:|---:|
| 06:25:40 | 33 | 1,526.31 | 46.25 |
| 06:25:50 | 118 | 12,719.36 | 107.79 |
| 06:26:00 | 186 | 38,678.22 | 207.95 |
| 06:26:10 | 74 | 5,457.16 | 73.75 |

The 06:26:00 window represented 45.26% of 411 trades and around 66.25% of $58,381.05 notional; average trade value $207.95 compared to session $142.05. The four window-level displayed notional amounts sum to $58,381.05 in this example; general rollups should sum stored decimals before rounding. Source: [historical window query results]({{ '/assets/data/day-08/historical-windows.csv' | relative_url }}).

![The four recorded windows with aligned count and notional bars.]({{ '/assets/images/day-08/historical-window-activity.svg' | relative_url }})

The product-level view also preserves the distinction between notional share and proportional price behavior: BTC accounts for 56.96% of notional, ETH 13.77%, while ADA leads the observed proportional range rankings at 7.75 bps. SUI's 6.97 bps is backed by only four trades. See [historical product metrics]({{ '/assets/data/day-08/historical-product-metrics.csv' | relative_url }}).

**Implication.** Observed trade activity, notional, normalized range and VWAP offer complementary features. Notional is traded value, not portfolio exposure or executable liquidity; a range is not a volatility estimate.

## MP-FIND-052 — Live Market Visualization
{: #mp-find-052}

**Finding.** A separate dashboard can follow the progress of the existing streaming job without altering the Day 07 Java computation.

**Evidence.** The five-minute Coinbase capture (300.36 seconds) delivered all 19,591 messages to Kafka. During the run, Grafana showed increasing counts and notional as ten-second windows were emitted and persisted. The Flink job `d69e94a574b98e6bea57b861c4fdd3cd` was still RUNNING after the capture with two running tasks, zero failed tasks and no pending operators. The UI supports absolute and rolling time ranges and a selected-product VWAP series.

![Original live screenshot at 13:28:55 Pacific.]({{ '/assets/images/day-08/live-132855.webp' | relative_url }})

**Implication.** A consumer may use the current data without operating the pipeline. Dashboard refresh cadence, processing-time window closure, and query latency jointly affect freshness; no end-to-end freshness SLA or event-time latency benchmark was measured.

## MP-FIND-053 — Multidimensional Live Activity
{: #mp-find-053}

**Finding.** The live screenshots show trade value changing more quickly than the measured count.

| Screenshot time (Pacific) | Trades | USD notional shown | Active products | Average trade (USD) |
|---|---:|---:|---:|---:|
| 13:28:55 | 2,334 | 452.52K | 20 | 193.88 |
| 13:29:24 | 4,161 | 1.30M | 20 | 312.55 |

![Original later live screenshot, showing growth in the count, notional and average trade value.]({{ '/assets/images/day-08/live-132924.webp' | relative_url }})

Captured displayed counts rose by 1,827 (78.3%) and average trade value by approximately 61.2%. Notional figures are approximate because of compact UI formatting, and the dashboard used a rolling five-minute interval. Thus the differences are changes between displayed snapshots, not a controlled fixed-interval return or proof of an anomaly. The observed pattern motivates features that combine counts, amounts and normalized price movement.

## MP-FIND-054 — Five-Minute Count Reconciliation
{: #mp-find-054}

**Finding.** All eligible match events in the observed five-minute capture are accounted for in the persisted window-count total.

| Source capture measure | Value |
|---|---:|
| Duration | 300.36 s |
| Captured / delivered envelopes | 19,591 / 19,591 |
| Average / peak interval MPS | 65.22 / 228.70 |
| `market.raw.trades` | 13,614 |
| `match` | 6,787 |
| `ticker` / `last_match` | 6,807 / 20 |
| `market.operational` | 5,977 |
| Heartbeats / subscriptions | 5,976 / 1 |
| Kafka failed / rejected / pending | 0 / 0 / 0 |
| Queue full events / backpressure seconds | 0 / 0.0 |
| Pending high-water mark | 134 |
| Raw payload / enqueued bytes | 5,447,511 / 7,582,930 |
| Average / max Kafka delivery latency | 29.15 / 581.251 ms |
| Recent-window p50 / p95 / p99 | 23.983 / 54.180 / 58.304 ms |
| Average trades/s | 22.60 |

The latency percentiles refer to the most recent 10,000 producer delivery samples, not the full pipeline's latency. Routing counts reconcile: 13,614 + 5,977 = 19,591; 6,787 + 6,807 + 20 = 13,614.

![Reconciliation across routing, processing and storage.]({{ '/assets/images/day-08/live-reconciliation.svg' | relative_url }})

| Scope | Rows | Trades | USD notional (rounded) | Active products | Window starts |
|---|---:|---:|---:|---:|---:|
| Day 07 | 45 | 411 | 58,381.05 | 18 | 4 |
| Day 08 | 387 | 6,787 | 2,387,021.10 | 20 | 31 |
| Combined | 432 | 7,198 | 2,445,402.15 | 20 | 35 |

The isolated query used `window_start >= toDateTime64('2026-12-26 21:26:00', 3, 'UTC')` before any later capture. Actual window boundaries: 21:26:20–21:31:30 UTC. The 31 processing-time buckets include partial first and last windows; they do not imply that ingestion lasted 310 seconds. No duplicate product/window keys appeared. See [session reconciliation]({{ '/assets/data/day-08/live-session-reconciliation.csv' | relative_url }}).

387 rows / 6,787 live matches ≈ 5.70%, or 17.54 trades per result row (94.30% record-count reduction). Relative to all 19,591 envelopes the reduction is 98.02%, but that includes filtering out nontrade events; neither figure measures byte compression. The possible 20 × 31 grid contains 620 product/window combinations; 387 nonempty rows (62.42%) were emitted. Absent rows do not demonstrate zero market activity if ingestion was interrupted.

**Implication.** This longer happy-path capture reconciles trade counts and verifies analytical serving. Exact event identities, independent volume/price replay for this capture, and failures involving replay or duplicate inserts were not tested.

## MP-FIND-055 — Development Memory Footprint
{: #mp-find-055}

**Finding.** The local ClickHouse low-memory adjustment coincided with a materially lower observed memory footprint, and Grafana fit within the existing Docker VM budget.

| Phase | ClickHouse memory | Sampled CPU |
|---|---:|---:|
| Before | 698.5 MiB | 47.46% |
| After adjustment | 493.1 MiB | 47.41% |
| After Grafana startup | 432.8 MiB | 44.25% |

The first difference is 205.4 MiB / 29.4%. The later Grafana startup snapshot showed 114.9 MiB and total five-container usage of 1,762.8 MiB. The Docker VM reports 10,446,544,896 bytes (9.73 GiB); aggregate configured container limits total 7,424 MiB, not including VM/host overhead. The screenshots and snapshots do not establish which cache or log setting individually caused the reduction.

![ClickHouse memory and aggregate deployment footprint.]({{ '/assets/images/day-08/memory-baseline.svg' | relative_url }})

**Implication.** The happy path fits the present development resources. The adjustment is not a recommendation for production; keep the ability to diagnose merges and enable additional telemetry when needed.

## MP-FIND-056 — Component-Specific Resource Demand
{: #mp-find-056}

**Finding.** In these individual Docker snapshots, ClickHouse dominated the sampled CPU usage while all five services stayed within their configured memory limits.

| Service | CPU during | CPU after | MiB during | MiB after | Limit MiB |
|---|---:|---:|---:|---:|---:|
| Grafana | 0.36% | 0.54% | 142.5 | 144.6 | 768 |
| ClickHouse | 80.97% | 52.57% | 497.6 | 571.8 | 1536 |
| Flink TaskManager | 4.04% | 1.39% | 658.7 | 645.8 | 1792 |
| Flink JobManager | 0.94% | 1.15% | 425.1 | 427.9 | 1280 |
| Kafka | 3.27% | 1.80% | 683.4 | 685.4 | 2048 |
| **Sum (memory only)** | — | — | **2407.3** | **2475.5** | **7424** |

These are point-in-time readings, not peaks or sustained averages. Docker CPU percentages are per-core normalized and are not percentage of all eight CPUs. The ClickHouse block I/O counters (2.17 GB reads; 6.45 GB → 6.76 GB writes) are cumulative for that container, not bytes attributable solely to this experiment. The remaining CPU activity could include background work, but its cause was not profiled. [Resource snapshot data]({{ '/assets/data/day-08/container-resource-snapshots.csv' | relative_url }}).

**Implication.** No observed resource exhaustion blocked the happy path. Synchronous per-row writes, merges and query workload are later tuning candidates if measured consequences warrant investigation.

## MP-FIND-057 — Analytical Serving Lifecycle Independence
{: #mp-find-057}

**Finding.** After a deliberate infrastructure recreation, completed analytical results remained accessible with no running Flink job.

**Evidence.** The reported dataset fingerprint matched exactly, `91321326917154459` before and after. Grafana's post-recreation screenshot shows the complete live-session result: 6,787 trades, $2.39M, 20 active products, $351.70 mean trade value. The cross-asset screenshot shows an ADA-USD VWAP series and range in bps. Flink's REST overview reported one TaskManager, two total and two available slots, and zero running, finished, cancelled or failed session jobs.

![Original post-recreation KPI and temporal views.]({{ '/assets/images/day-08/restart-overview.webp' | relative_url }})

![Original post-recreation cross-asset dashboard, with ADA-USD selected.]({{ '/assets/images/day-08/restart-cross-asset.webp' | relative_url }})

**Implication.** The data producer's availability is decoupled from access to its completed analytical outputs. A checksum is a practical regression fingerprint, not a cryptographic guarantee. No active-write crash recovery, automatic state restoration or independent post-recreation row-by-row comparison was demonstrated.

## MP-FIND-058 — Repeatable Infrastructure Lifecycle
{: #mp-find-058}

**Finding.** Five independently composed services can be brought down and recreated in a dependency-aware sequence while retaining their persisted objects.

| Service | Before recreation | After recreation |
|---|---|---|
| Kafka | ea0ccee1c129 | cf98e16a5d80 |
| ClickHouse | 512e78302d65 | 0b8286c6099b |
| Flink JobManager | 4189bda1a6e4 | dd29f722370e |
| Flink TaskManager | ea1a7a528238 | b566d560f530 |
| Grafana | 443c998a1e70 | 2a8b259230ea |

Kafka still listed all seven topics: `__consumer_offsets`, `market.dlq`, `market.operational`, `market.raw.orderbook`, `market.raw.trades`, `market.test.large-message`, `market.test.messaging`. Topic names establish persisted topic metadata, not validation of every retained message. Grafana relies on `grafana-data` for UI-created configuration, with the exported dashboard JSON maintained separately. The root script extension uses the actual path `infrastructure/monitoring/grafana/docker-compose.yml`. Do not delete named volumes.

![Startup and shutdown sequence with separate persistent stores.]({{ '/assets/images/day-08/lifecycle-persistence.svg' | relative_url }})

**Implication.** The local happy path now has a repeatable start/stop baseline. Job submission and ingestion are intentionally manual after startup. Fault tolerance, schema quality, archiving, provisioning automation and performance tuning remain future work.

## Evidence index

Original user-provided exports (unchanged):
- [Historical summary]({{ '/assets/data/day-08/historical-summary-export.csv' | relative_url }})
- [Historical per-product Explore values]({{ '/assets/data/day-08/historical-products-export.csv' | relative_url }})
- [Formatted time bounds]({{ '/assets/data/day-08/timezone-formatted-export.csv' | relative_url }})
- [Numeric epoch bounds]({{ '/assets/data/day-08/timezone-epoch-export.csv' | relative_url }})

Transcribed/derived tables from the session:
- [Historical window measurements]({{ '/assets/data/day-08/historical-windows.csv' | relative_url }})
- [Historical product metrics derived from exact Day 07 data]({{ '/assets/data/day-08/historical-product-metrics.csv' | relative_url }})
- [Live session reconciliation]({{ '/assets/data/day-08/live-session-reconciliation.csv' | relative_url }})
- [Container resource snapshots]({{ '/assets/data/day-08/container-resource-snapshots.csv' | relative_url }})

See the [Day 08 journal]({{ '/devlog/2026/12/25/market-activity-visualization.html' | relative_url }}) for the full narrative and screenshots.
