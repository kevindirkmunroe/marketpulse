## Director's Commentary- Notes on Day O2 findings
After reviewing journal, I wanted to go over the reasons why certain decisions were made, in a 
more conversational manner.

## The Core Problem
Before provisioning Kafka brokers or picking partition keys for a live Coinbase feed, we needed ground-truth telemetry. Guessing throughput leads to over-provisioned clusters or hot-partition meltdowns during market volatility.

## What Actually Happened (The Mystery)
We ran three 15-minute capture benchmarks scaling from 3 to 20 trading pairs.

* **The Unexplained Freeze:** Runs A (3 pairs) and B (10 pairs) silently froze around the ~730-second mark, whereas Run C (20 pairs) ran the full 900 seconds cleanly. *Why did lower-volume streams stall while the heavier stream survived?* That is an immediate red flag for our production consumer resilience (likely missing ping/pong timeout handling or silent socket drops).
* **The 4x Burst Factor:** While 20 pairs averaged a modest **64 EPS** (~1.53 GB/day uncompressed), micro-bursts spiked to **261.56 EPS**—over **4x** the baseline. Provisioning for averages would choke downstream consumers during volatility.

## Deep Dive: Three Mental Models from the Data
1. **The "BTC Gravity" Skew Problem:** Partitioning by `product_id` is the obvious default to preserve event ordering, but our profiling exposed severe structural skew: **BTC alone generated 62% to 75% of all market events** across runs. In a 6-partition Kafka topic, one partition will carry ~70% of the load while five sit mostly idle.
2. **Heartbeats Scale Linearly (1 msg/sec/pair):** In Run C (20 pairs over 900s), we received exactly **18,000 heartbeats** (`20 pairs * 900s = 18,000`). Operational noise accounted for **31% of total traffic** (20 EPS out of 64 EPS). Filtering heartbeats at the ingestion edge before hitting Kafka will instantly cut storage and network overhead by a third.
3. **The Duplicate Trade Trap:** `ticker` and `match` channels overlap closely, and initial `last_match` snapshots replay historical state on connect. Counting trades across both—or failing to filter `last_match`—will silently inflate volume metrics. **Rule of thumb:** Derive trade volume strictly from streaming `match` events.

## Architectural Decisions & Trade-offs
* **Partitioning Strategy:** Start with `product_id` across **6 partitions** (targeting 1,000 EPS sustained / 5,000 EPS replay). *Trade-off:* We accept the 70% BTC skew initially because preserving strict per-pair ordering is mandatory for order book reconstruction. If consumer lag spikes on the BTC partition, we will pivot to key salting + two-stage Flink aggregation.
* **Replay Safety Net:** Persisting raw JSONL with UTC ingestion timestamps gives us deterministic replay to test Flink backpressure without hitting Coinbase rate limits.

## Next Investigation
* Diagnose why Runs A and B froze at ~730s—implement explicit WebSocket read timeouts and auto-reconnect logic before trusting long-running ingestion.

Next: [Day 03 — Kafka Infrastructure & Partition Engineering]({{ '/devlog/2026/12/13/kafka-infrastructure.html' | relative_url }})
