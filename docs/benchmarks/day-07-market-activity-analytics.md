---
layout: page
title: "Day 07 — Market Activity Analytics: Engineering Findings"
permalink: /benchmarks/day-07-market-activity-analytics/
---

## Scope and evidence

Local baseline on a 16 GB Intel MacBook Pro: Kafka 3.9.1, Java 17, Flink 2.1.0, ClickHouse 25.8.33.6. One 30-second live Exchange capture on December 23 local time (December 24 UTC). Source file: `data/raw/coinbase/events_20261224_062544_465978.jsonl` and its accompanying summary. The following findings are based on the supplied terminal transcript, not a new benchmark or risk backtest. SQL below assumes the isolated run's table; use specific time filters for a populated table.

| ID | Title | Finding |
|---|---|---|
| [MP-FIND-038](#mp-find-038) | Independent Financial Reconciliation | Per-product counts, volumes and extrema agree with a separate raw-data calculation. |
| [MP-FIND-039](#mp-find-039) | End-to-End Decimal Precision | Decimal strings and explicit fixed-scale storage preserve the observed financial values. |
| [MP-FIND-040](#mp-find-040) | Financial Invariant Validation | All eight validity checks passed; no duplicate product/window key appeared. |
| [MP-FIND-041](#mp-find-041) | Multidimensional Market Activity | Trade frequency and traded notional answer different questions. |
| [MP-FIND-042](#mp-find-042) | Cross-Asset Metric Normalization | Basis-point ranges compare proportional price movement across price scales. |
| [MP-FIND-043](#mp-find-043) | Temporal Granularity | Window-level activity and session-level movement provide distinct views. |
| [MP-FIND-044](#mp-find-044) | Observation Density and Metric Interpretation | Sparse or flat-price windows limit the evidence behind a metric. |
| [MP-FIND-045](#mp-find-045) | Aggregate Composability | Counts, sums and extrema support valid larger-interval rollups. |
| [MP-FIND-046](#mp-find-046) | Cross-System Rounding Semantics | Java/Python rounding and ClickHouse truncation differ at the last decimal digit. |
| [MP-FIND-047](#mp-find-047) | Normalized Volume-Weighted Price Position | VWAP's position within the observed range locates the weighted mean, not trade direction. |

## MP-FIND-038 — Independent Financial Reconciliation
{: #mp-find-038}

**Finding.** Financial aggregates independently reconstructed from raw JSONL matched the persisted per-product totals and price extrema.

**Evidence.** The source summary recorded 1,443 envelopes, all delivered to Kafka with zero failure, rejection or pending messages. Of these 862 were routed to `market.raw.trades` (411 match, 431 ticker, 20 last_match), and 581 to `market.operational` (580 heartbeat, one subscription confirmation). The Flink parser emitted only live matches. ClickHouse reported 45 analytical rows / 411 trades / 18 products / four processing-time windows, spanning 06:25:40–06:26:20 UTC. Thus 411 eligible trades became 45 product/window rows (about 9.13 trades per row); the row reduction is not a measured byte-compression ratio.

![Raw capture and Kafka/Flink/ClickHouse paths reconcile at the 411 match trades.]({{ '/assets/images/day-07/reconciliation.svg' | relative_url }})

The independent Python program `ingestion.validation.reconcile_market_activity` processed the raw capture directly and reported 411 trades, 18 distinct products and $58,381.05002653578689 total quote notional. The grouped ClickHouse results matched all five numeric fields for each of the 18 products: count, base sum, quote sum, minimum, maximum (90/90 comparisons). See [per-product reconciliation evidence]({{ '/assets/data/day-07/product-reconciliation.csv' | relative_url }}) for both recorded session VWAPs and core measures. For example:

| Product | Trades | Base volume | Quote volume (USD) | Low | High |
|---|---:|---:|---:|---:|---:|
| BTC-USD | 228 | 0.69499215 | 33254.991271714 | 47842.61 | 47860.81 |
| ETH-USD | 39 | 5.19248702 | 8036.4296940068 | 1547.5 | 1547.99 |
| NEAR-USD | 4 | 1378.647 | 3061.0012419 | 2.2199 | 2.2206 |
| SOL-USD | 27 | 52.78977248 | 3149.6081765211 | 59.65 | 59.68 |

**Implication.** Independently checking the financial values validates much more than counting messages. This compares session-level aggregates, not identities of individual trades, their exact assignment to each processing-time window, or all 45 individual stored VWAP computations. It is not a guarantee of exactly-once delivery under failure.

## MP-FIND-039 — End-to-End Decimal Precision
{: #mp-find-039}

**Finding.** Decimal representation and precision checks at the storage boundary preserved the observed monetary totals and price extrema.

**Evidence.** The schema declares all six financial columns as `Decimal(38,18)`. The Java accumulator uses BigDecimal and the writer uses exact-scale checks plus explicit decimal-string conversion. The writer and aggregate tests include tiny quantities (e.g., 0.00001234 × 0.00000001 = 0.0000000000001234), excess scale and excess precision; all 14 new tests passed. In the live reconciliation, ADA quote volume 3049.2092687465265 and DOT quote volume 1.501343118549 matched exactly. No binary floating-point conversion is needed for these stored sums.

![The decimal precision path from string input to exact accumulation and fixed-scale analytical storage.]({{ '/assets/images/day-07/decimal-pipeline.svg' | relative_url }})

**Implication.** Treat the numeric representation as part of the data contract. Derived VWAP still needs a rounding policy; the observed values fit the chosen scale/precision, not every imaginable future product or trade. Float64 conversions in exploratory percentage queries are for display, not monetary accumulation.

## MP-FIND-040 — Financial Invariant Validation
{: #mp-find-040}

**Finding.** The stored dataset satisfied the intended numerical and temporal constraints for the happy path.

**Evidence.** The following `countIf` checks all returned zero:

| Check (invalid when…) | Invalid rows |
|---|---:|
| trade_count = 0 | 0 |
| base_volume ≤ 0 | 0 |
| quote_volume ≤ 0 | 0 |
| min_price ≤ 0 | 0 |
| max_price < min_price | 0 |
| price_range differs from max_price − min_price | 0 |
| vwap outside [min_price, max_price] | 0 |
| window duration differs from 10,000 ms | 0 |

Final duplicate check:

```sql
SELECT product_id, window_start, count() AS records
FROM market_activity
GROUP BY product_id, window_start
HAVING records > 1;
```

Result: **0 rows**, 0.025 s. All 38 Java unit tests passed (5 test classes, no failures, errors or skips).

**Implication.** Invariants and independent reconciliation complement one another. Passing invariants alone cannot prove a calculated value is correct. MergeTree's ordering key does not prevent a future duplicate insert.

## MP-FIND-041 — Multidimensional Market Activity
{: #mp-find-041}

**Finding.** Trade count and USD notional tell different stories about the same market sample.

```sql
SELECT product_id, sum(trade_count) AS trades,
       round(sum(quote_volume), 2) AS usd_notional,
       round(100. * sum(trade_count) / sum(sum(trade_count)) OVER (), 2)
           AS trade_share_pct,
       round(100. * toFloat64(sum(quote_volume)) /
             sum(toFloat64(sum(quote_volume))) OVER (), 2)
           AS notional_share_pct
FROM market_activity
GROUP BY product_id
ORDER BY usd_notional DESC;
```

| Product | Trades | USD notional | Trade share | Notional share |
|---|---:|---:|---:|---:|
| BTC-USD | 228 | 33,254.99 | 55.47% | 56.96% |
| ETH-USD | 39 | 8,036.43 | 9.49% | 13.77% |
| XRP-USD | 31 | 3,294.26 | 7.54% | 5.64% |
| SOL-USD | 27 | 3,149.61 | 6.57% | 5.39% |
| NEAR-USD | 4 | 3,061.00 | 0.97% | 5.24% |
| ADA-USD | 16 | 3,049.21 | 3.89% | 5.22% |
| LINK-USD | 4 | 2,037.51 | 0.97% | 3.49% |

![Selected products' trade-count share versus traded-dollar share in one capture.]({{ '/assets/images/day-07/activity-concentration.svg' | relative_url }})

NEAR had four trades worth $3,061, close to SOL's $3,149.61 across 27 trades. Mean observed trade size in quote currency was $765.25 vs approximately $116.65 respectively. This is a comparison of executed trades, not an estimate of outstanding orders, liquidity or typical activity.

**Implication.** Monitor several complementary measures; a count threshold alone can miss a large traded-notional interval. A production risk threshold requires a longer history and a defined decision.

## MP-FIND-042 — Cross-Asset Metric Normalization
{: #mp-find-042}

**Finding.** Absolute price differences do not provide a meaningful cross-asset common scale. The session's relative high-low range in basis points (bps) is one simple normalization.

```sql
SELECT product_id, sum(trade_count) AS trades,
       min(min_price) AS session_min, max(max_price) AS session_max,
       session_max - session_min AS absolute_range,
       round(10000.0 * toFloat64(absolute_range) /
             toFloat64(session_min), 4) AS range_bps
FROM market_activity GROUP BY product_id ORDER BY range_bps DESC;
```

![Observed session price ranges in basis points for eight products.]({{ '/assets/images/day-07/normalized-range.svg' | relative_url }})

ADA's absolute range was only $0.00010 compared with BTC's $18.20, but the respective normalized ranges were 7.7489 and 3.8041 bps (1 bp = 0.01%). This high-low statistic is not a volatility estimate or a return; the numerator is always nonnegative.

**Implication.** Normalize market features when instruments use different base units and price scales.

## MP-FIND-043 — Temporal Granularity
{: #mp-find-043}

**Finding.** A full-session range is not necessarily contained in one window, nor can it be obtained by summing the windows' ranges.

```sql
SELECT product_id, window_start, trade_count, min_price, max_price, price_range,
       round(10000.0 * toFloat64(price_range) /
             toFloat64(min_price), 4) AS range_bps
FROM market_activity ORDER BY range_bps DESC LIMIT 10;
```

| Product | Window start (UTC) | Trades | Range (bps) |
|---|---|---:|---:|
| XRP-USD | 06:25:50 | 6 | 6.3484 |
| ADA-USD | 06:26:00 | 14 | 3.8730 |
| SOL-USD | 06:25:50 | 8 | 3.3529 |
| SOL-USD | 06:26:00 | 10 | 3.3523 |
| ETH-USD | 06:26:00 | 20 | 3.1664 |
| LTC-USD | 06:26:10 | 9 | 3.0552 |
| BTC-USD | 06:26:00 | 113 | 2.8385 |
| HBAR-USD | 06:25:50 | 5 | 2.1622 |
| DOGE-USD | 06:26:00 | 3 | 1.9904 |
| XLM-USD | 06:26:00 | 4 | 1.9832 |

![ADA session high-low range versus the largest individual range; XRP's observed extremes occurred in one window.]({{ '/assets/images/day-07/time-granularity.svg' | relative_url }})

XRP's entire observed session range (6.3484 bps) was captured in one ten-second window. ADA's session range (7.7489 bps) exceeded its largest individual window range (3.8730 bps).

**Implication.** Store explicit timestamps and the rollup components; the useful aggregation level should follow the question. The time boundaries here denote processing time and not exchange event time.

## MP-FIND-044 — Observation Density and Metric Interpretation
{: #mp-find-044}

**Finding.** A zero or small metric is not necessarily evidence of a quiet market.

**Evidence.** Twenty products were subscribed, but only 18 supplied live matches in this capture. Flink emitted 45 nonempty product/window groups instead of 80 potential combinations. BCH-USD and DOT-USD each had just one trade in the session, which necessarily gave zero range. AAVE, LINK and ATOM had multiple trades with the same observed price. XRP's six trades in its 06:25:50 window gave the largest proportional range, whereas BTC had 113 trades in its 06:26:00 window with a smaller proportional range.

**Implication.** Retain trade count and distinguish missing observations from zero values. Extreme or zero range/VWAP-position observations with few trades may not be reliable risk features without more evidence; no thresholds are inferred from this sample.

## MP-FIND-045 — Aggregate Composability
{: #mp-find-045}

**Finding.** Storing additive sums and extrema makes the larger-period measures mathematically composable.

| Field | Rollup |
|---|---|
| trade_count | sum(count) |
| base_volume | sum(base_volume) |
| quote_volume | sum(quote_volume) |
| min_price | min(min_price) |
| max_price | max(max_price) |
| price_range | rolled-up max minus rolled-up min |
| vwap | rolled-up quote volume divided by rolled-up base volume |

![Two example windows demonstrate why averaging their VWAPs produces the wrong result.]({{ '/assets/images/day-07/aggregate-composability.svg' | relative_url }})

```sql
SELECT product_id, sum(trade_count) AS trades,
       sum(base_volume) AS total_base_volume,
       sum(quote_volume) AS total_quote_volume,
       divideDecimal(sum(quote_volume), sum(base_volume), 18) AS session_vwap
FROM market_activity GROUP BY product_id ORDER BY total_quote_volume DESC;
```

BTC's session totals were 0.69499215 BTC and $33254.991271714; dividing the latter by the former gives the session VWAP. Never average the four individual window VWAPs without weighting; they represent different quantities. Sum base volumes only within a product, not across unlike assets; quote volume may be totaled for the USD-quoted products in this capture.

**Implication.** Calculate simple, composable sufficient statistics early. Derived ratios are then recoverable at new time scales without recomputing raw trades, subject to a consistent window selection and no duplicates.

## MP-FIND-046 — Cross-System Rounding Semantics
{: #mp-find-046}

**Finding.** The two systems agree on the core values, but the session-VWAP quotient has a different final-digit rounding convention.

**Evidence.** Python used HALF_UP to 18 decimals; the SQL query used `divideDecimal(...,18)` (truncation for these positive values). For BTC:

| Implementation | Result |
|---|---|
| Python | 47849.448762427028852053 |
| ClickHouse | 47849.448762427028852052 |

Ten of 18 products matched exactly; BTC, ETH, XRP, NEAR, LTC, XLM, SUI and DOGE differed by precisely 0.000000000000000001. The reconciliation CSV records both numeric values. All 18 agree within that one-unit-of-last-place tolerance. This comparison is of derived session VWAP, not the stored, per-window VWAP.

**Implication.** Separate genuinely inconsistent data from expected rounding differences; compare under a documented precision policy.

## MP-FIND-047 — Normalized Volume-Weighted Price Position
{: #mp-find-047}

**Finding.** The normalized VWAP-relative position provides interpretable context inside the observed high-low price span.

```sql
SELECT product_id, window_start, trade_count,
       round(quote_volume, 2) AS usd_notional,
       min_price, max_price, vwap,
       round(100.0 * toFloat64(vwap - min_price) /
             nullIf(toFloat64(price_range), 0), 2) AS vwap_position_pct
FROM market_activity
WHERE price_range > 0
ORDER BY usd_notional DESC LIMIT 15;
```

![Simple illustrative price scale showing low-weighted and high-weighted examples.]({{ '/assets/images/day-07/vwap-position.svg' | relative_url }})

| XRP-USD window (UTC) | Trades | USD notional | VWAP position |
|---|---:|---:|---:|
| 06:25:50 | 6 | 2,014.31 | 9.03% |
| 06:26:00 | 7 | 561.44 | 70.32% |
| 06:26:10 | 13 | 410.98 | 90.22% |

![XRP VWAP positions on separate normalized window scales.]({{ '/assets/images/day-07/xrp-vwap-positions.svg' | relative_url }})

The SOL 06:26:10 window had five trades, a low of 59.66, a high of 59.67 and VWAP 59.660000000035418899: position rounds to 0.00%, not literally zero. Position is undefined when range is zero. Percentages refer to each window's own range; even the increasing XRP positions do not prove increasing prices, a trend, or order imbalance.

**Implication.** The derived measure can be used as one exploratory feature alongside observations, notional and relative range. It is not a measure of portfolio exposure or a standalone trading/risk signal.

## Baseline operational observations

After startup, the four containers consumed about 1.89 GiB combined (Kafka 637.2 MiB, ClickHouse 710.6 MiB, JobManager 244.7 MiB, TaskManager 337.7 MiB). Two slots were initially available. The Kafka startup producer warning reported coordinator load in progress and retried; the final delivery counters showed 1,443/1,443, zero failures or rejections, no queue-full events or backpressure waits. Producer latency p50/p95/p99 was 32.608/62.180/552.652 ms, maximum 563.695 ms, with pending high-water mark 67. These are descriptive measurements, not an attribution of cause, end-to-end latency measurements or a capacity limit.

At final inspection, job 49acaaf8d5893caa19acf969ea6fc366 was RUNNING, with duration 7,672,000 ms (2h 7m 52s since submission), two running tasks, zero failed and zero pending operators. This is a point-in-time check, not proof of uninterrupted service or recovery behavior. Keep the observability data and tests; revisit outlier analysis after establishing the system-level use case.
