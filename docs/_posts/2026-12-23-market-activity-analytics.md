---
layout: post
title: "Day 07 — From Data Processing to Financial Intelligence"
categories: [devlog]
permalink: /devlog/2026/12/23/market-activity-analytics.html
tags: [flink, clickhouse, kafka, financial-analytics, reconciliation, vwap]
excerpt: "Extending MarketPulse from trade counts to windowed volume, traded notional, price ranges and VWAP, independently reconciling 411 live trades across 18 products and exploring the first economically meaningful market features."
---

## Objective

Day 06 established the first working live-to-persistent analytical path. Day 07 builds on that path with financial metrics, making the data useful for questions about market activity rather than pipeline operation alone. The focus remains on happy-path correctness, unit tests and evidence; advanced tuning and additional experiments can wait until a business requirement makes them necessary.

![Day 07 pipeline from Exchange WebSocket through Kafka and Flink to the market_activity table.]({{ '/assets/images/day-07/pipeline-architecture.svg' | relative_url }})

*Figure 1. The existing ingestion, routing and parsing are reused; the new job produces richer analytical records. Other raw topics remain retained and are outside the current transformation.*

## Incremental market activity

The new job uses the same per-product, ten-second **processing-time** tumbling windows as the trade-count job. Flink maintains incremental state via the `MarketActivityAggregate` and `MarketActivityAccumulator` and emits a `MarketActivity` record for each nonempty window.

![Keyed accumulator creation, incremental updates, and finalization into a market activity row.]({{ '/assets/images/day-07/accumulator-lifecycle.svg' | relative_url }})

*Figure 2. Flink's window operator owns the logical accumulator lifecycle; only five running fields are required.*

| Measure | Definition | Unit |
|---|---|---|
| Trade count | Number of eligible match events | Trades |
| Base volume | Sum of trade quantities | Units of base asset |
| Quote volume | Sum of trade price × quantity | USD (for this capture) |
| Minimum price | Lowest execution price | USD/base unit |
| Maximum price | Highest execution price | USD/base unit |
| Price range | Max − min | USD/base unit |
| VWAP | Quote volume / base volume | USD/base unit |

The first five measures are the accumulator's sufficient statistics for these seven metrics. No list of original trades is required in window state. `MarketActivityWindowFunction` supplies window start/end and product; range and VWAP are derived from the state. The original trade-count job/table remains available as a reference.

## Financial precision and storage

The new table `marketpulse.market_activity` stores the key, time bounds, UInt64 count, and six financial columns as Decimal(38,18), with a MergeTree sorting key on (product_id, window_start). Java computes the products and sums using BigDecimal, rounds VWAP once to 18 decimals (HALF_UP), and passes fixed-scale decimal strings to the synchronous HTTP writer. Explicit decimal conversion avoids an unintended binary floating-point step.

![Price and size remain decimal through parsing, calculation, and storage.]({{ '/assets/images/day-07/decimal-pipeline.svg' | relative_url }})

*Figure 3. The input, calculation, rounding and storage boundaries are explicit.*

The wider system can derive more measures from the stored components. In particular, the session VWAP is the sum of quote volumes divided by the sum of base volumes, not the simple mean of the window VWAPs.

![Valid rollups sum notionals and quantities before dividing.]({{ '/assets/images/day-07/aggregate-composability.svg' | relative_url }})

*Figure 4. A simple example shows why averaging window VWAPs is incorrect when their volumes differ.*

## Live verification

The infrastructure startup script brought up Kafka, ClickHouse and Flink. The old analytical table retained 38 rows and a total of 338 trades. All 38 Java unit tests passed (24 earlier tests and 14 new tests), and the deployed job plan confirmed two parallelism-one chains, with the Kafka source and trade parser feeding the keyed window via a hash exchange, and both print and ClickHouse writer outputs.

The single 30-second capture (30.31 seconds measured) on December 24 UTC recorded 1,443 messages. All were delivered to Kafka. Of the 862 raw trade-topic messages, 411 were live match events; heartbeat and control messages remained separate.

![The source match count independently reconciles to 411 trades across 45 ClickHouse analytical rows.]({{ '/assets/images/day-07/reconciliation.svg' | relative_url }})

*Figure 5. One isolated live capture, independently compared through raw JSONL and the streaming pipeline.*

| Check | Result |
|---|---:|
| Kafka delivered / enqueued | 1,443 / 1,443 |
| Failed / rejected / pending | 0 / 0 / 0 |
| Source matches / sum of stored counts | 411 / 411 |
| Stored analytical rows | 45 |
| Products with matches / distinct windows | 18 / 4 |
| Total captured USD notional | $58,381.05002653578689 |
| Independent per-product core value comparisons | 90 / 90 |
| Financial and timing invariant failures | 0 across 8 checks |
| Duplicate product/window keys | 0 |

The windows spanned 06:25:40–06:26:20 UTC. The separate Python validator reconciled counts, base volume, quote volume and price extrema from the raw capture by product. Session VWAP calculations matched within 10⁻¹⁸, with eight final-digit differences attributable to HALF_UP versus truncation. This is not a per-window independent membership check or an exactly-once guarantee. The final job status was RUNNING with both tasks running.

## First financial questions

### Which assets account for the activity?

![Trade share and traded-dollar share for selected products.]({{ '/assets/images/day-07/activity-concentration.svg' | relative_url }})

*Figure 6. Selected products from the 18 observed. BTC accounted for 55.47% of trades and 56.96% of traded notional.*

NEAR's four trades totaled $3,061, nearly SOL's notional across 27 trades ($3,149.61). Counts alone would tell a substantially different story.

### How can price movement be compared across products?

![Price range in basis points for selected products.]({{ '/assets/images/day-07/normalized-range.svg' | relative_url }})

*Figure 7. High-low range expressed relative to each product's observed low, in basis points.*

ADA's session price range was 7.7489 bps versus BTC's 3.8041 bps, despite BTC's much larger absolute dollar difference. The normalized range is a descriptive measure, not a formal volatility estimate.

![Comparison of session-relative and maximum window-relative ranges for ADA and XRP.]({{ '/assets/images/day-07/time-granularity.svg' | relative_url }})

*Figure 8. A session's range can span several windows; XRP's extrema occurred in one window while ADA's did not.*

### Where was the volume-weighted price within the observed range?

![Positions of XRP's VWAP within the respective observed window ranges.]({{ '/assets/images/day-07/xrp-vwap-positions.svg' | relative_url }})

*Figure 9. The same normalized definition applied independently to three XRP windows. This is not evidence of a trend.*

Compute VWAP position as 100 × (VWAP − min) / (max − min) when range is positive. A position near zero locates the volume-weighted mean near the window low. A position near 100 locates it near the high. The statistic is undefined for a zero range, does not indicate trade direction, and should be interpreted alongside observation count. The detailed explanation appears in the commentary below.

## Engineering findings

| ID | Title | Finding |
|---|---|---|
| [MP-FIND-038]({{ '/benchmarks/day-07-market-activity-analytics/#mp-find-038' | relative_url }}) | Independent Financial Reconciliation | Per-product counts, volumes and extrema agree with a separate raw-data calculation. |
| [MP-FIND-039]({{ '/benchmarks/day-07-market-activity-analytics/#mp-find-039' | relative_url }}) | End-to-End Decimal Precision | Decimal strings and explicit fixed-scale storage preserve the observed financial values. |
| [MP-FIND-040]({{ '/benchmarks/day-07-market-activity-analytics/#mp-find-040' | relative_url }}) | Financial Invariant Validation | All eight validity checks passed; no duplicate product/window key appeared. |
| [MP-FIND-041]({{ '/benchmarks/day-07-market-activity-analytics/#mp-find-041' | relative_url }}) | Multidimensional Market Activity | Trade frequency and traded notional answer different questions. |
| [MP-FIND-042]({{ '/benchmarks/day-07-market-activity-analytics/#mp-find-042' | relative_url }}) | Cross-Asset Metric Normalization | Basis-point ranges compare proportional price movement across price scales. |
| [MP-FIND-043]({{ '/benchmarks/day-07-market-activity-analytics/#mp-find-043' | relative_url }}) | Temporal Granularity | Window-level activity and session-level movement provide distinct views. |
| [MP-FIND-044]({{ '/benchmarks/day-07-market-activity-analytics/#mp-find-044' | relative_url }}) | Observation Density and Metric Interpretation | Sparse or flat-price windows limit the evidence behind a metric. |
| [MP-FIND-045]({{ '/benchmarks/day-07-market-activity-analytics/#mp-find-045' | relative_url }}) | Aggregate Composability | Counts, sums and extrema support valid larger-interval rollups. |
| [MP-FIND-046]({{ '/benchmarks/day-07-market-activity-analytics/#mp-find-046' | relative_url }}) | Cross-System Rounding Semantics | Java/Python rounding and ClickHouse truncation differ at the last decimal digit. |
| [MP-FIND-047]({{ '/benchmarks/day-07-market-activity-analytics/#mp-find-047' | relative_url }}) | Normalized Volume-Weighted Price Position | VWAP's position within the observed range locates the weighted mean, not trade direction. |

See the [engineering findings]({{ '/benchmarks/day-07-market-activity-analytics/' | relative_url }}) for evidence and analytical SQL, the [implementation recipe]({{ '/recipes/day-07-market-activity-analytics/' | relative_url }}) for the development and validation sequence, and [ADR-007]({{ '/decisions/007-composable-financial-aggregation/' | relative_url }}) for the precision and aggregation decisions.

## Limitations and next steps

The seven stored measurements and derived features such as average trade notional, normalized range and VWAP position establish a small initial financial feature catalog. A future risk-monitoring use case might combine these with longer historical baselines and order-book measures. No validated risk signal, predictive model or decision threshold exists yet. Order-book reconstruction, event-time watermarks, checkpoint tuning, state backend comparisons, batching and extensive throughput tests remain deferred. Retain tests and observability while proceeding to higher-level functionality.

## Director’s Commentary

### The Difference Between Correct Data and Meaningful Data

#### The mental hurdle

Until now, much of my attention has been on getting bytes from one component to another. The trade count was a useful first test, but I could not tell from that count alone what those trades represented economically. A count of four large trades can mean something quite different from a count of four small trades. With the addition of price and volume, I can finally start asking questions about the market instead of just questions about the pipeline.

There was also a shift in how I thought about computation. With a conventional Java application, I am accustomed to deciding when to create an object and how long to keep it. Here, I define the accumulator and its operations, but Flink owns the lifetime of the keyed window state. That separation is what allows the same logic to operate across multiple products and time windows without my managing a collection of objects myself.

#### Key Q&A insights

**“where are MarketActivityAccumulator objects created”**

Flink calls `MarketActivityAggregate.createAccumulator()` when it needs an initially empty accumulator for a key/window. The application does not construct an accumulator for every incoming trade. Instead, the aggregate's `add()` incrementally updates its logical window state with each eligible trade. When the window fires, the accumulated result is passed to the window function, which attaches the product and time boundaries and calculates the final metrics. The accumulator can be serialized or restored; I should not assume the same Java object instance stays in memory throughout its lifecycle. Although `merge()` is useful for combining independent partial aggregates, these nonmerging tumbling windows do not normally need that operation.

The important distinction for me is that the accumulator is a running calculation, not a container holding all of the original trade events.

**“I don't think I understand what VWAP(position) represents”**

VWAP is the volume-weighted average price, or total traded quote value divided by total base quantity. VWAP position asks a different question: where does that weighted price sit between the observed minimum and maximum?

For example, imagine three prices of $100, $105 and $110. If 80, 10 and 10 units trade at those prices, the VWAP is $101.50. It sits 15% of the way from the low to the high. If the quantities are reversed, the VWAP is $108.50, or 85% of the way up the same range. The price range has not changed, but the location of the volume-weighted mean has.

![Illustrative example contrasting VWAP positions at 15% and 85% on the same price range.]({{ '/assets/images/day-07/vwap-position.svg' | relative_url }})

It is not the percentage of trades or volume that occurred at a specific price, not a portfolio position, and not evidence of buying or selling pressure by itself. When every trade occurs at the same price, the range is zero and the position is undefined. A thinly traded window can also produce an extreme position without providing much evidence about the wider market.

#### The broader realization

The earlier question about a risk-management use case is beginning to have a concrete answer. A future monitoring system could compare the relative price range and traded notional of different instruments or flag unusually active intervals. Today's measurements are only building blocks for that kind of question. A short sample cannot establish an anomaly threshold, volatility model or liquidity assessment. I need a longer history and an actual decision to support before treating these features as risk signals.

I also want to keep the experimentation discipline established on Day 04: the evidence that a system is functioning is more useful right now than a long sequence of experiments to find its limits. Independent financial reconciliation and tests were worth doing because wrong numbers would undermine every later use case. Tuning producer latency or adding complex recovery and watermark strategies without seeing the consequences of their absence would not move that objective forward yet.

#### The aha rule of thumb

**Validate the numbers independently before interpreting what they mean. Then ask which measurement would actually change a decision.**

- [🎬 Day 07 — The Difference Between Correct Data and Meaningful Data]({{ '/color-journal/day-07/' | relative_url }})

Next: [Day 08 — From Financial Intelligence to Live Market Visualization]({{ '/devlog/2026/12/25/market-activity-visualization.html' | relative_url }})