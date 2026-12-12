---
layout: post
title: "Day 02B — Level 2 Data Profiling & Order Book Semantics"
categories: [devlog]
permalink: /devlog/2026/12/11/level2-data-profiling.html
tags: [python, streaming, order-book, profiling, data-quality]
excerpt: "Capturing over one million price-level updates, investigating repeated order book snapshots, and translating real market data semantics into Kafka and Flink requirements."
---

## Objective

Extend MarketPulse beyond executed trades to available liquidity without expanding into individual order lifecycle tracking or trading. Keep the existing Exchange connector and add the public Advanced Trade level2 and heartbeats channels. No authentication or additional connection orchestration is required for the tested scope.

## Understanding the source data

The Exchange matches/ticker channels describe executed activity (ticker also provides best bid/ask information); Advanced Trade level2 describes aggregated outstanding liquidity. A trade is a transaction; an order book update is a state mutation. A reduction in ask quantity could reflect an execution or cancellation, so level2 alone cannot establish the cause. Trade volume, VWAP and volatility complement spread, depth, imbalance and estimated slippage. See [source data semantics]({{ '/architecture/source-data-semantics/' | relative_url }}) for the worked example and processing contract.

## Implementation

Added a separate connector and configuration, reused JSONL persistence, extended the classifier for channel-based envelopes and expanded the shared profiler to count messages, nested events, snapshot entries and incremental price-level updates independently. A 30-second BTC smoke test yielded 576 messages, 38,939 snapshot entries and 5,991 incremental updates; the snapshot occupied approximately 4.31 MB in reserialized JSON. This exposed workload amplification and the need to accommodate large Kafka records (MP-FIND-002).

## Benchmark results

Three sequential captures, approximately 15 minutes each, completed on a single connection per session. MB denotes decimal megabytes of source payload, not disk usage.

| Metric | D: BTC | E: BTC/ETH/SOL | F: 20 products |
|---|---:|---:|---:|
| Duration (s) | 900.97 | 899.40 | 900.80 |
| Messages | 16,162 | 39,057 | 102,906 |
| Market messages | 15,260 | 38,156 | 102,005 |
| Average MPS | 17.94 | 43.43 | 114.24 |
| Peak interval MPS | 20.05 | 51.22 | 171.11 |
| Incremental updates | 151,571 | 321,941 | 615,548 |
| Average UPS | 168.23 | 357.95 | 683.33 |
| Peak interval UPS | 359.74 | 681.60 | 1,409.48 |
| Updates per incremental event | 9.93 | 8.44 | 6.04 |
| Largest incremental batch | 197 | 266 | 280 |
| Snapshot events | 1 | 3 | 23 |
| Snapshot entries | 38,910 | 70,793 | 188,666 |
| Snapshot bytes | 4,263,542 | 7,771,420 | 20,440,031 |
| Incremental bytes | 18,486,358 | 40,272,209 | 81,425,405 |
| Total bytes | 22,930,320 | 48,227,827 | 102,051,986 |

Total: 158,125 messages, 1,089,060 incremental updates, 173,210,133 bytes. Together with Day 02: 269,175 messages and 205,518,825 source bytes, excluding smoke tests.

## Source-dependent workload skew (MP-FIND-003)

BTC represented 62.44% of Day 02 Exchange market messages but only 23.71% of Experiment F level2 updates. ETH represented 23.58% of level2 updates. Different units and capture periods preclude causal comparison, but the distributions motivate independent topic sizing. Within F, BTC alone generated 145,978 updates (162.05 UPS); BTC/ETH/SOL generated 317,970 (352.99 UPS); all products generated 615,548 (683.33 UPS). Heartbeats stayed near one per connection per second, unlike the Exchange feed's approximately one per product per second.

## MP-002: unexpected additional snapshots

Twenty products produced 23 snapshots. FIL, UNI and XRP each received two within the first second. No incremental events for those products occurred before or between their snapshots.

| Product | Sequences | Separation (ms) | Entries first/second | Overlap | Changed quantities | Added/removed |
|---|---|---:|---|---:|---:|---|
| FIL | 1/104 | 871.79 | 2365/2365 | 99.9155% | 14 | 1/1 |
| UNI | 16/49 | 221.74 | 4300/4299 | 99.6517% | 6 | 7/8 |
| XRP | 20/57 | 282.75 | 13890/13890 | 100% | 0 | 0/0 |

The XRP state was identical despite distinct envelope metadata. FIL and UNI state changed without observed intervening updates. Evidence strongly supports repeated complete initialization snapshots rather than disjoint segments; internal cause and formal sequencing guarantees remain unknown. Message completeness, event completeness and state correctness are separate guarantees.

MP-FIND-004: preserve original messages and provisionally replace complete snapshots rather than accumulate them. Cumulative snapshot entries (188,666) exceed first-snapshot entries (168,112) by 20,554, or 12.23%. Latest-snapshot entries total 168,111, not a simultaneous measurement of live state. See [ADR-002]({{ '/decisions/002-orderbook-initialization/' | relative_url }}).

## Capacity and next steps

At F's incremental rate, approximately 59.04 million updates and 7.81 GB/day (234.30 GB/30 days). Adding Day 02's 1.53 GB/day yields roughly 9.34 GB/day or 280 GB/month before recurring snapshots, Advanced control traffic, storage wrappers, replication and derived data. These are constant-rate extrapolations, not forecasts.

Proposed targets: 1,000 incoming messages/s sustained, 5,000 replay messages/s, 3,000 level2 updates/s sustained, 10,000 UPS stress, 16 MiB payload allowance with coordinated Kafka limits and overhead, 24-hour local retention and replication factor 1. Separate raw and normalized trade/orderbook topics are proposed. Preserve product ordering for book reconstruction; do not indiscriminately salt keys.

The captures demonstrate observed workloads, not maximum capacity or loss-free operation. Sequence validation, reconnect handling, resource monitoring, regression of the Exchange connector and long-running tests remain outstanding. MP-001 (earlier Exchange stalls) remains open. MP-002 empirical investigation is complete; protocol validation and reconstruction tests remain follow-ups.

[Day 02B — Step-by-step technical recipe]({{ '/recipes/day-02b-level2-profiling/' | relative_url }})
