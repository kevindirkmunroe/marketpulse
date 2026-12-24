---
layout: page
title: "ADR-007 — Composable Financial Aggregation and Decimal Precision"
permalink: /decisions/007-composable-financial-aggregation/
---

**Status:** Accepted for the initial local baseline (December 23, 2026).

## Context

Day 06 proved a source-to-storage path for trade counts. The next step is economically meaningful analytical features, without introducing order-book state, event-time complexity or an additional runtime. Coinbase sends prices and quantities as decimal strings. A trade count alone cannot describe traded value or observed price movement.

## Decision

- Reuse the versioned raw trade topic, `TradeEventParser` and match-only flat map. Preserve the raw archive, operational topic and order-book topic.
- Create a separate MarketActivity job and consumer group. Use the existing ten-second processing-time, per-product tumbling windows, parallelism one and latest offsets for the live baseline.
- Maintain five fields in incremental state: count, base-volume sum, quote-volume sum, minimum and maximum price. Derive range and VWAP at window emission. Merge counts and sums by addition; merge extrema by min/max.
- Use Java `BigDecimal` throughout financial computation (price × size, exact addition, min/max). Round derived VWAP once to scale 18 with HALF_UP. Use `Decimal(38,18)` for all financial columns in ClickHouse, explicitly serialize decimal strings, and reject values that would require lossy scale conversion or exceed precision. Use `toDecimal128('...',18)` in the HTTP INSERT.
- Retain the existing trade_counts table and job code for reference. Add a new `market_activity` MergeTree table and Sink V2 implementation. Keep the synchronous HTTP writer (one row per insert) and print branch for the happy path.
- Independently reconcile per-product totals and extrema from JSONL; validate financial invariants and duplicate product/window keys. For longer-window VWAP, divide summed notionals by summed base volumes rather than averaging already-computed VWAPs.

![Five-field incremental accumulator and final derived metrics.]({{ '/assets/images/day-07/accumulator-lifecycle.svg' | relative_url }})

## Alternatives considered

| Alternative | Why not now |
|---|---|
| Buffer every trade then calculate at window close | Unnecessary for these composable metrics; keep raw trades separately. |
| Binary floating point for financial calculations | Introduces representation and accumulation error; explicit decimal precision gives an auditable baseline. |
| Store only VWAP/range | Discards the components required for correct rollups. |
| Accumulate event-time windows with advanced watermarks | Event timestamps are retained, but the first use case has not required late-data policy yet. |
| Batch or async sink, checkpoint-coordinated writes | Important for throughput/recovery; not required to complete this baseline. |

## Consequences and limits

The logical accumulator has a fixed number of fields, not a fixed number of serialized bytes (arbitrary-precision numbers can grow). Decimal storage has finite range and scale; the writer fails on incompatible inputs rather than silently rounding stored sums. Processing-time buckets depend on arrival/processing time, not exchange time. MergeTree's sorting key is not a unique constraint. The isolated reconciliation supports financial correctness for that capture, not exactly-once delivery or error-free behavior during recovery. ClickHouse `divideDecimal(...,18)` truncates the quotient rather than applying Java/Python HALF_UP; comparisons must account for the final decimal digit.

No risk model, order-book reconstruction, active failure test, checkpoint policy or production performance target is introduced by this decision.

## Evidence

[Day 07 engineering findings]({{ '/benchmarks/day-07-market-activity-analytics/' | relative_url }})
