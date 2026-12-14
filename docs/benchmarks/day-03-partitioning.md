---
layout: page
title: "Day 03 — Partition Workload Benchmarks"
permalink: /benchmarks/day-03-partitioning/
---

## Method

Offline deterministic assignment using Kafka-compatible Murmur2 on UTF-8 product keys. Same capture per source for each partition count. Exchange C: `events_20261211_072353_010398.jsonl` (900.16 s); Advanced F: `events_20261212_062906_887429.jsonl` (900.8 s). Compact reserialized payload bytes exclude Kafka overhead. Operational/control envelopes excluded. Advanced snapshot entries count cumulative initialization work, not simultaneous state size. No multi-product envelopes observed. This is a distribution simulation, not a throughput benchmark.

| Source | Records | Bytes | Snapshot entries | Incremental updates | Skipped |
|---|---:|---:|---:|---:|---:|
| Exchange | 39,610 | 13,582,324 | 0 | 0 | 18,001 |
| Advanced | 102,005 | 101,865,436 | 188,666 | 615,548 | 901 |

## Exchange records by partition

| Partitions | Counts in partition order | Max/mean | Max share |
|---|---|---:|---:|
| 3 | 28320, 2630, 8660 | 2.14 | 71.50% |
| 6 | 2022, 2630, 5232, 26298, 0, 3428 | 3.98 | 66.39% |
| 12 | 830, 2630, 966, 1564, 0, 3266, 1192, 0, 4266, 24734, 0, 162 | 7.49 | 62.44% |

Maximum bytes: 9,763,177 / 9,075,335 / 8,538,026. BTC alone accounts for 24,734 records, setting the lower bound for product-keyed assignment.

## Advanced Trade

| Partitions | Active | Max records | Max bytes | Max snapshot entries | Max updates | Update max/mean | Update max share |
|---|---:|---:|---:|---:|---:|---:|---:|
| 3 | 3 | 47,806 | 50,884,235 | 86,271 | 318,688 | 1.55 | 51.77% |
| 6 | 5 | 32,451 | 36,928,069 | 64,883 | 232,716 | 2.27 | 37.81% |
| 12 | 9 | 22,112 | 27,632,151 | 38,902 | 193,996 | 3.78 | 31.52% |

| Partitions | Incremental updates in partition order |
|---|---|
| 3 | 318688, 34861, 261999 |
| 6 | 85972, 34861, 230606, 232716, 0, 31393 |
| 12 | 21676, 34861, 36610, 86738, 0, 26821, 64296, 0, 193996, 145978, 0, 4572 |

At six partitions, records peak on P2 while bytes, snapshot entries and updates peak on P3. At twelve, P8 (ETH, DOT, FIL, NEAR) has 193,996 updates while BTC alone on P9 has 145,978, the largest individual product workload. Snapshot entries peak on P9. A workload-aware assignment could potentially reduce the maximum further without splitting products.

## Interpretation

Maximum Exchange record load falls 7.14% from 3 to 6 and 5.95% from 6 to 12. Advanced maximum update load falls 26.98% and 16.64% respectively. Max/mean rises as mean decreases even while absolute maximum falls. Active partitions are 3, 5 and 9 for both captures. These limited observation windows do not establish future workload distributions or actual broker capacity. Compare live lag and processing latency before revising the provisional six-partition choice.

[ADR-003]({{ '/decisions/003-kafka-partitioning/' | relative_url }}) · [Journal]({{ '/devlog/2026/12/13/kafka-infrastructure.html' | relative_url }})
