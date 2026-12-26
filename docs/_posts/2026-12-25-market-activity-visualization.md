---
layout: post
title: "Day 08 — From Financial Intelligence to Live Market Visualization"
categories: [devlog]
permalink: /devlog/2026/12/25/market-activity-visualization.html
tags: [grafana, clickhouse, flink, kafka, visualization, docker, lifecycle]
excerpt: "Adding Grafana to the MarketPulse pipeline, building a ten-panel market activity dashboard, reconciling a five-minute live capture of 6,787 trades and $2.39 million in traded notional, and demonstrating that analytical data and dashboard configuration survive full infrastructure recreation."
---

## Objective

Day 07 demonstrated that MarketPulse could produce correct, composable financial aggregates. Day 08 makes those aggregates accessible to a consumer. Instead of inspecting TaskManager output or typing a SQL query for every question, a user can view market activity, choose a product, and change the observation interval in Grafana.

The goal is a working analytical serving layer, not a production trading platform or a performance competition. No new ingestion channels or Flink aggregation code are required. The local session began December 25, 2026 (Pacific time) and concluded December 26; persisted timestamps are UTC.

![Coinbase to Kafka to Flink to ClickHouse to Grafana, with the operational topic kept separate.]({{ '/assets/images/day-08/serving-architecture.svg' | relative_url }})

*Figure 1. Grafana reads the existing analytical table; ingestion and processing remain independent of the visualization layer.*

## 1. Establish the resource and data baseline

Kafka, the Flink JobManager and TaskManager, and ClickHouse were running on the Intel MacBook Pro. Docker reported eight CPUs and 10,446,544,896 bytes (9.73 GiB) of VM memory. Flink had two task slots and no active jobs. ClickHouse still held the Day 07 baseline: 45 product/window rows, 411 trades across 18 products and $58,381.05 in USD notional. This gives us a known dataset against which to test Grafana before starting new ingestion.

ClickHouse initially used 698.5 MiB out of its 1.5 GiB limit. A development-only low-memory configuration reduced the observed usage to 493.1 MiB (−205.4 MiB, approximately −29.4%). The contemporaneous CPU readings were 47.46% and 47.41%; the snapshots show a memory reduction, not a CPU improvement. The proposed limits addressed caches, background merge concurrency and internal telemetry, rather than the size of persistent analytical data. Later, before the live test, ClickHouse used 432.8 MiB.

![ClickHouse memory snapshots before and after the low-memory configuration, and resource use during live capture.]({{ '/assets/images/day-08/memory-baseline.svg' | relative_url }})

*Figure 2. Resource snapshots are evidence of the local baseline, not controlled causal measurements.*

## 2. Add a read-only serving layer

Grafana 12.3.0 was added under `infrastructure/monitoring/grafana/docker-compose.yml`, with a 768 MiB limit, one CPU, a persistent `grafana-data` volume and the ClickHouse datasource plugin 4.26.0. The browser-facing port is bound to localhost at 3000. The health endpoint returned database status `ok`; the installed plugin list confirmed the intended version.

The dashboard data source is **MarketPulse ClickHouse**. The intended separation is a Grafana administrator account for UI configuration and a dedicated ClickHouse reader (`grafana_reader`) for querying `marketpulse`. The service connects over the shared Docker network using `clickhouse:8123` and the HTTP protocol. It does not use the native ClickHouse port or the Flink writer's credentials.

The first connection failed with `[unknown] [handshake] unexpected packet [72] from server`. The port was correct, but the Grafana connection protocol was Native. Switching to HTTP produced **Data source is working**. Password changes for the database user and Grafana UI login are separate concerns.

![Localhost browser access, Docker-internal HTTP query path, and separate database writer and reader identities.]({{ '/assets/images/day-08/connection-boundaries.svg' | relative_url }})

*Figure 3. Correct protocol and identity are part of the connection contract. The reader grant is the intended least-privilege configuration; a separate write-denial test was not recorded.*

## 3. Verify the time filter and arithmetic

Explore returned 411 trades and 18 products from the existing dataset. The [original summary CSV]({{ '/assets/data/day-08/historical-summary-export.csv' | relative_url }}) and [product CSV]({{ '/assets/data/day-08/historical-products-export.csv' | relative_url }}) preserve the presentation-level exports. The exported decimal values are rounded; the Day 07 raw-to-database reconciliation remains the source of exact financial precision.

The first absolute time range gave zero trades even though “Last 2 days” returned 411. Querying numeric epochs revealed that the requested range had been shifted eight hours: a formatted range of 06:25–06:27 was represented by epochs for 14:25–14:27 UTC, while the actual data window starts were 06:25:40–06:26:10 UTC. Entering the corresponding Pacific time on December 23 (22:25:30–22:26:30) restored the intended UTC range; both the macro-filter and explicit-bound queries returned 411. The evidence establishes a timezone interpretation mismatch, not a bug in the data.

![The intended UTC period compared with a range shifted eight hours and the corresponding Pacific time.]({{ '/assets/images/day-08/timezone-diagnostic.svg' | relative_url }})

*Figure 4. Numeric timestamps revealed the mismatch that was obscured by formatted timestamps.*

Another error occurred when calculating average trade value. ClickHouse's `divideDecimal` rejected the unsigned integer denominator; converting it to Decimal fixed the type mismatch but the null-denominator attempt still raised division by zero for an empty range. The baseline query uses a nonzero denominator for the computation and returns NULL for an empty trade set, rather than inventing a zero-dollar average. See the recipe for the defensive query. The nonempty result was verified; a separately logged empty-range regression test remains outstanding.

## 4. Build a single market activity dashboard

The ten panels share a time filter. There are two scopes: the whole observed market and a selected product. The product dropdown filters the VWAP time series, while the other panels summarize the selected time range across products.

| Panel | Visualization | Interpretation |
|---|---|---|
| Total Trades | Stat | Count of live match events |
| Traded Notional | Stat | Sum of USD quote volume |
| Active Products | Stat | Products with at least one observed trade |
| Average Trade Value | Stat | Total USD notional / total trades |
| Trade Activity Over Time | Bars | Trades per ten-second window |
| Trade Notional Over Time | Bars | USD notional per window |
| Market Notional Concentration | Donut | Relative share of traded USD notional |
| Normalized Price Range | Horizontal bars | Session high–low relative to low, in basis points |
| Product VWAP Over Time | Line with points | Volume-weighted mean price for the selected product per window |
| VWAP Position Within Price Range | Bar gauge | Session weighted mean's position within its observed range |

![Original Grafana screenshot of the four historical KPI panels.]({{ '/assets/images/day-08/historical-kpis.webp' | relative_url }})

*Figure 5. The first four panels correctly display the known Day 07 baseline.*

![Original Grafana screenshot of historical KPI panels plus trade-count and traded-notional time series.]({{ '/assets/images/day-08/historical-overview.webp' | relative_url }})

*Figure 6. The same dashboard adds the temporal view. The x-axis is displayed in the browser's Pacific timezone. The four windows agree with the ClickHouse query: 33, 118, 186 and 74 trades.*

![Original Grafana screenshot of the cross-asset donut, normalized range, BTC VWAP and VWAP position panels.]({{ '/assets/images/day-08/historical-cross-asset.webp' | relative_url }})

*Figure 7. The cross-asset and selected-product views turn stored aggregates into interpretable observations. The early screenshot displays the range unit as “b/s”; use a custom bps suffix, meaning basis points, not bits per second.*

![Original Grafana screenshot of product dropdown and aggregate KPIs.]({{ '/assets/images/day-08/product-selector.webp' | relative_url }})

*Figure 8. The product selector is separate from the time range. The later lifecycle screenshot shows the ADA-USD selection.*

### What the historical data tells us

The four historical windows show different levels of participation and traded value:

| Window start (UTC) | Trades | USD notional | Average trade (USD) |
|---|---:|---:|---:|
| 06:25:40 | 33 | 1,526.31 | 46.25 |
| 06:25:50 | 118 | 12,719.36 | 107.79 |
| 06:26:00 | 186 | 38,678.22 | 207.95 |
| 06:26:10 | 74 | 5,457.16 | 73.75 |

![Paired bars for four verified windows show trades and traded notional separately.]({{ '/assets/images/day-08/historical-window-activity.svg' | relative_url }})

*Figure 9. The 06:26:00 window contributes 45.26% of trades but approximately 66.25% of notional. Its average trade value exceeds the session average.*

BTC and ETH together account for 70.73% of traded notional (56.96% and 13.77%). ADA has the largest proportional session range at 7.75 bps despite its much lower nominal price; SUI has a range of 6.97 bps based on only four trades. A basis point is 0.01 percentage point: 7.75 bps corresponds to a 0.0775% range, not 7.75%.

VWAP position describes the weighted mean's location between the observed minimum and maximum; it is not a buy/sell signal, and is undefined if the range is zero. These metrics support market surveillance and risk research but do not establish market depth, executable liquidity, statistical volatility or portfolio exposure.

## 5. Run the live pipeline for five minutes

The existing `MarketActivityJob` was deployed, and the Coinbase Exchange connector captured for a requested 300 seconds (300.36 measured). Grafana refreshed while the pipeline was active. Two real snapshots roughly 29 seconds apart show the change in both trade frequency and traded value.

![Live dashboard at approximately 13:28:55 Pacific: 2,334 trades and $452.52K traded notional.]({{ '/assets/images/day-08/live-132855.webp' | relative_url }})

*Figure 10. Live capture in progress: 2,334 trades, $452.52K, 20 products, average trade value $193.88.*

![Live dashboard at approximately 13:29:24 Pacific: 4,161 trades and $1.30M traded notional.]({{ '/assets/images/day-08/live-132924.webp' | relative_url }})

*Figure 11. About 29 seconds later: 4,161 trades, approximately $1.30M, 20 products, average trade value $312.55. The rolling five-minute view is not a fixed-session counter.*

### End-to-end reconciliation

| Metric | Observed |
|---|---:|
| Envelopes captured and delivered to Kafka | 19,591 / 19,591 |
| Market topic messages | 13,614 |
| Eligible match events | 6,787 |
| Operational/control messages | 5,977 |
| Failed / rejected / pending producer messages | 0 / 0 / 0 |
| Average ingestion throughput | 65.22 messages/s |
| Peak interval throughput | 228.70 messages/s |
| Average live trades/s | 22.60 |
| ClickHouse analytical rows in new session | 387 |
| Distinct products / window starts | 20 / 31 |
| ClickHouse total trades | 6,787 |
| USD notional | 2,387,021.10 |
| Average trade value (USD) | 351.70 |
| Duplicate product/window keys | 0 |

![Five-minute session reconciliation from 19,591 envelopes to 6,787 matches and 387 retained analytical rows.]({{ '/assets/images/day-08/live-reconciliation.svg' | relative_url }})

*Figure 12. Counts match the source summary exactly. The 387 new rows added to the previous 45 give 432 total rows; 411 + 6,787 = 7,198 trades. The new session spans 21:26:20–21:31:30 UTC. The 31 aligned windows do not imply a 310-second capture.*

The Flink job remained RUNNING with both tasks running and no failed or pending operators. About 94.30% fewer analytical rows than live input match events is a record-count reduction, not a measured storage-compression ratio. The count reconciliation is not an independent financial replay like Day 07, nor proof of exactly-once behavior under failure.

During this run, the five containers used about 2.35 GiB of reported memory combined; afterward, about 2.42 GiB. ClickHouse had the largest sampled CPU usage (80.97% during and 52.57% afterward), while Flink and Grafana remained lighter. No new capacity experiment is warranted on this evidence alone.

## 6. Verify lifecycle independence

The root startup and shutdown scripts were extended to include Grafana, preserving all named volumes and removing the Kafka-owned shared network last. The actual Compose path is `infrastructure/monitoring/grafana/docker-compose.yml`.

Grafana's UI-created data source and dashboard live in its named volume. The exported dashboard JSON belongs at `infrastructure/monitoring/grafana/dashboards/market-activity.json` for source control and portability; relocating that export does not change runtime behavior unless file provisioning is explicitly configured. Export is not the same as provisioning.

![Lifecycle ordering and persistent volumes survive the container recreation; Flink session job does not.]({{ '/assets/images/day-08/lifecycle-persistence.svg' | relative_url }})

*Figure 13. The full stack is recreated without deleting persistent named volumes.*

The lifecycle check produced new container IDs for all five services. The dataset fingerprint was **91321326917154459** before and after recreation. Kafka's seven topic names remained visible. Grafana displayed the completed session again, and the product selection was usable even though Flink reported zero running jobs, one TaskManager and both slots available.

![Actual post-recreation Grafana screenshot with 6,787 trades and $2.39M traded notional.]({{ '/assets/images/day-08/restart-overview.webp' | relative_url }})

*Figure 14. Historical dashboard access is independent of the current stream-processing job.*

![Actual post-recreation Grafana screenshot of cross-asset panel summaries and ADA-USD VWAP.]({{ '/assets/images/day-08/restart-cross-asset.webp' | relative_url }})

*Figure 15. The saved dashboard and product-variable-driven view are visible after recreation. The corrected bps suffix is visible.*

This was an orderly shutdown and recreation test with ingestion complete. The matching fingerprint and dashboard evidence establish the observed persistence baseline, not transactional durability under arbitrary crashes, replay correctness or automatic Flink state restoration. The session job must be submitted separately; its previous in-flight state was not restored.

## Director’s Commentary — The Difference Between Having Data and Seeing Data

### The mental hurdle

Until Day 08, I could see that the pipeline was working by inspecting terminal output and querying ClickHouse. Today I could watch the activity rise in real time and begin to ask what was happening in the market. I did not have to change any of the existing financial calculations to achieve that. The separation between producing data and consuming it is starting to feel concrete.

The exercise also reminded me that a visualization layer can introduce its own correctness problems. I was looking at real data that I had already reconciled, yet Grafana showed zero trades. The issue turned out to be interpretation of the time range. The fact that a formatted timestamp looks correct is not enough: the numeric epoch is what determines which records a query actually selects.

### Key Q&A insights

**“is there a better way to share results besides cut-paste, which removes the formatting”**

Grafana's panel inspection/export feature offers CSV for tabular results, and a screenshot preserves the visualization and context. CSV export is useful for comparing counts and checking time bounds numerically. Formatted exports can round financial values, so I should keep the original raw data and SQL results as the accuracy reference.

**“Are the Market Activity Time Series on the same dashboard or new dashboard”**

The same dashboard. The KPI cards, timelines, concentration and range panels describe the same interval from different perspectives. The product variable lets me change the VWAP time-series view without making a separate dashboard for each asset. The whole-market panels remain conceptually separate from that selected-product view.

**“before step 7, briefly explain what bps is again”**

A basis point is one hundredth of a percentage point. One percent is 100 bps. Since price levels differ greatly across products, a relative high–low range is more useful for comparison than the absolute dollar difference. That does not make the range a measure of realized volatility or a prediction.

**“did you mean /infrastructure/monitoring/grafana/docker-compose.yml?”**

Yes. The actual repository path matters. Both lifecycle scripts must point to the Grafana Compose file under monitoring, and the shutdown order must remove Grafana before ClickHouse and Kafka. Kafka owns the shared network and goes down last.

**“I moved the saved market-activity.json to /grafana/dashboards, where is that json file referenced, I may have to update the reference to reflect the directory change”**

The saved export is not the running dashboard. Grafana stores the manually created dashboard in its persistent database in the named volume. The repository JSON is a portable representation for backup, import or future provisioning. Merely moving it into `infrastructure/monitoring/grafana/dashboards/` does not require a runtime path change; explicit provisioning would. The exported file is worth committing, but the credentials are not.

### Problems that taught me something

- A ClickHouse password change is not a Grafana administrator password change. The failed datasource handshake was resolved by choosing HTTP instead of Native on port 8123. Protocol selection matters even when network reachability is fine.
- Average trade value exposed two issues: `divideDecimal` requires Decimal operands, and an empty aggregate still needs a safe denominator. A missing average should not be represented as a real zero-dollar trade.
- The initial ClickHouse memory snapshot was higher than I expected for a small dataset. I chose a modest development configuration and moved on after observing about a 29% reduction. The remaining CPU usage is worth noting, but profiling internal background tasks can wait until it becomes a limiting factor.
- Observing the live dashboard change from 2,334 to 4,161 trades while average trade value also rose made it clear that count and notional measure different dimensions of the same activity. It was a useful observation, not evidence of an anomaly or a prediction.
- The most revealing lifecycle result was that I could shut down and recreate the streaming infrastructure, and the consumer could still see completed analytical results. The prior Flink session did not return automatically, but its finished output remained available.

### Principle

**A data platform becomes useful when its consumers can access and interpret its results independently of the processes that produce them.**

The happy-path vertical slice is now visible: capture, transport, computation, persistence, and consumption. The next steps can focus on data quality, recovery and an analytical use case without prematurely tuning every component.

*Editorial note: first-person commentary reconstructed from the Day 08 conversation; quoted questions are the actual questions posed during the session.*

## Further reading

- [Day 08 recipe — installation, panel SQL and lifecycle validation]({{ '/recipes/day-08-market-activity-visualization/' | relative_url }})
- [Day 08 engineering findings — evidence and limitations]({{ '/benchmarks/day-08-market-activity-visualization/' | relative_url }})
- [ADR-008 — Independent analytical serving]({{ '/decisions/008-independent-analytical-serving/' | relative_url }})
- [Day 07 — From Data Processing to Financial Intelligence]({{ '/devlog/2026/12/23/market-activity-analytics.html' | relative_url }})

Day 08 establishes the baseline analytical consumer. Future work should address schema validation, archival and failure recovery in the context of what this complete vertical slice needs.

- [🎬 Day 08 — The Difference Between Having Data and Seeing Data]({{ '/color-journal/day-08/' | relative_url }})
