---
layout: page
title: "MarketPulse — Understanding the Source Data"
permalink: /architecture/source-data-semantics/
---

## Business purpose and scope

MarketPulse combines executed activity with available liquidity to support market risk intelligence, not trading or individual-order surveillance. The selected Exchange matches/ticker/heartbeat and Advanced Trade level2/heartbeats feeds are complementary, not simply basic and detailed versions of the same data. The API families themselves support other channels outside our scope.

| Aspect | Exchange matches/ticker | Advanced Trade level2 |
|---|---|---|
| Represents | Executed trades; ticker also includes quotes | Aggregated outstanding quantity by price and side |
| Processing | Transaction stream, windowed aggregation | State mutation stream, keyed reconstruction |
| Metrics | Volume, VWAP, returns, volatility | Spread, depth, imbalance, estimated slippage |
| Limitations | No full depth or individual order lifecycle | No individual order IDs or reliable cause of quantity changes |

## Worked example (illustrative)

| Side | Price (USD) | Quantity (BTC) |
|---|---:|---:|
| Ask | 47,538 | 2.4 |
| Ask | 47,537 | 1.8 |
| Ask | 47,536 | 0.5 |
| Bid | 47,535 | 0.8 |
| Bid | 47,534 | 1.5 |
| Bid | 47,533 | 3.0 |

Best bid is the highest buy price; best ask is the lowest sell price. Spread is $1. Depth measures available quantity over a specified price range; liquidity is the ability to transact without substantial price impact. Imbalance can be defined as (bid depth − ask depth)/(bid depth + ask depth) for a specified range, with a zero-denominator guard.

A purchase of 0.2 BTC at $47,536 produces a trade at that price and quantity. All else equal, the ask level falls from 0.5 to 0.3 BTC. A cancellation of 0.2 BTC can produce the same book change without a trade. Level2 cannot reliably distinguish these causes. Do not assume one-to-one correspondence across independently delivered feeds. Estimated slippage from walking the book is not a guaranteed execution price.

## Source schemas and semantics

Exchange messages have top-level `type`, typically `product_id`, and trade fields such as `trade_id`, `price`, `size`, `time`. Count `match` as executed trades; `last_match` is initialization and ticker can overlap matches. Do not double count. Heartbeats and subscriptions are operational/control messages.

Advanced Trade messages have an envelope (`channel`, `timestamp`, `sequence_num`), nested `events`, and for `l2_data` events a `product_id`, `type` (snapshot/update), and `updates` array. Each update contains `side`, `price_level`, `new_quantity`, `event_time`. Use decimal precision or canonical scaled integers; in Java canonicalize BigDecimal keys because equals is scale-sensitive. `new_quantity` is absolute replacement, not an additive delta; zero removes the level. A complete snapshot initializes or replaces the book. Preserve envelope and nested ordering, source provenance, ingestion time and event time. Do not infer sequence scope from the field name; validate against protocol and capture before gap detection.

## Processing and quality

Use keyed Flink state per product and side/price, with snapshot generation and validity metadata. Do not publish book metrics before valid initialization. Preserve raw messages even if state is identical. Reapplying the same current state is idempotent, but stale snapshots can roll back newer state; ordering and idempotency are separate. Do not salt order book keys without an explicit ordered reconstruction design. Align trade and liquidity features by event time with explicit freshness and missing-data policies; never assume cross-feed sequence numbers are comparable.

Message completeness, underlying event completeness and reconstructed state correctness are separate guarantees. Day 02B observed refreshed snapshots without intervening updates; this does not prove transport loss or establish server guarantees. See [ADR-002]({{ '/decisions/002-orderbook-initialization/' | relative_url }}).

## Workload units

MPS counts WebSocket envelopes; nested EPS counts events; UPS counts incremental price-level entries, excluding snapshot entries. Snapshot size measures initialization work, not necessarily concurrent state cardinality. A BTC smoke test had 38,939 snapshot entries and approximately 4.31 MB snapshot JSON; the longer BTC run averaged 9.93 incremental entries/event. Large records and downstream fan-out require independent sizing. Source-dependent skew requires independent partition measurements.

## Engineering principle

Data engineering is not simply transportation of data between systems. Understanding what data represents, its limitations and business semantics determines the correct processing strategy. Infrastructure decisions follow from data and business requirements rather than technology selection alone.
