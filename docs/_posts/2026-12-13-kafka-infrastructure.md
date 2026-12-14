---
layout: post
title: "Day 03 — Kafka Infrastructure & Partition Engineering"
categories: [devlog]
permalink: /devlog/2026/12/13/kafka-infrastructure.html
tags: [kafka, kraft, docker, partitioning, reliability]
excerpt: "Building a persistent Kafka messaging layer, validating a 4.3 MB order book snapshot, simulating partition workloads with real market data, and testing retention and broker restart recovery."
---

## Objective

Translate the observed workloads from Days 02 and 02B into a durable messaging layer for MarketPulse. The target is 1,000 incoming messages/s sustained and 5,000 replay messages/s, with downstream targets of 3,000 incremental updates/s sustained and 10,000 stress updates/s. These are design targets, not measured throughput.

## Infrastructure

Deployed Apache Kafka 3.9.1 using the official pinned Docker image, a single combined KRaft broker/controller, a named data volume and separate internal and host listeners. No ZooKeeper is required. Docker had 8 CPUs, 9.729 GiB memory and 37.4 GB available in its virtual filesystem. Kafka was allocated 2 GiB with a 1 GiB maximum Java heap; the idle observation was 352.4 MiB and 1.71% CPU. Existing unrelated containers were stopped, not deleted.

| Topic | Partitions | Retention | Nominal total byte retention |
|---|---:|---:|---:|
| market.raw.trades | 6 | 24 h | 3 GiB |
| market.raw.orderbook | 6 | 24 h | 9 GiB |
| market.operational | 1 | 24 h | 256 MiB |
| market.dlq | 1 | 72 h | 512 MiB |

Replication factor is one. Retention bytes apply per partition; segment-based deletion and skew mean these are not hard disk quotas or guaranteed replay windows. Local plaintext listeners are not a production security configuration.

## Large-message integrity

Published a real BTC snapshot as one uncompressed Kafka record on an isolated test topic. The compact JSON record was 4,301,617 bytes excluding the newline. Producer and consumer files were both 4,301,618 bytes; `cmp` and SHA-256 matched (`2a4cb487de01f28841099e499a2c982cc8000183840fb024a79cd3e06bf66433`). This validates the tested snapshot, not the entire proposed 16 MiB application allowance. Broker batch limit is 17 MiB, replica fetch and test producer request/consumer partition fetch limits 18 MiB.

## Partition experiments

Replayed the assignment calculation offline against the same 20-product captures for 3, 6 and 12 partitions. Kafka-compatible Murmur2 was checked against observed BTC, ETH and SOL assignments. No broker throughput was measured by this simulation.

| Maximum partition workload | 3 | 6 | 12 |
|---|---:|---:|---:|
| Exchange records | 28,320 | 26,298 | 24,734 |
| Advanced records | 47,806 | 32,451 | 22,112 |
| Advanced incremental updates | 318,688 | 232,716 | 193,996 |
| Advanced snapshot entries | 86,271 | 64,883 | 38,902 |

From 3 to 12 partitions, maximum Exchange record workload fell 12.66%, while maximum Advanced update workload fell 39.13%. The Exchange BTC hot key imposes a lower bound; Advanced Trade benefits from separating more active products. Six partitions remain the provisional MVP choice. See [benchmark report]({{ '/benchmarks/day-03-partitioning/' | relative_url }}) and [ADR-003]({{ '/decisions/003-kafka-partitioning/' | relative_url }}).

## Messaging and recovery

Keyed console producer/consumer tests confirmed per-product partition assignment and append order. Two independent consumer groups consumed the same six records and committed their own offsets. During preparation for restart, the one-hour test retention expired all six records. Earliest offsets advanced to log-end offsets rather than resetting. Extended test retention to 24 hours, published six new records and verified both groups resumed at their previous positions.

After a controlled `docker restart`, cluster ID `5L6g3nShT-eMCtK--X86sw` remained unchanged, leader epoch advanced from 1 to 2, and metadata high watermark advanced from the earlier baseline 13,158 to 14,207. All seven topic names and six replacement records were recovered. Both groups retained all six committed partition offsets (0, 0, 4, 6, 0, 2) with zero lag. No group replay was required to restore those positions.

## Engineering findings

| ID | Finding |
|---|---|
| MP-FIND-005 | Large-message transport integrity: the tested snapshot survived byte-for-byte. |
| MP-FIND-006 | Hash partitioning does not guarantee balanced key distribution. |
| MP-FIND-007 | Skew depends on records, bytes, snapshot entries and incremental updates. |
| MP-FIND-008 | No multi-product envelopes were observed in the tested Level 2 capture; validate this at ingestion. |
| MP-FIND-009 | A hot key imposes a lower bound on maximum partition load. |
| MP-FIND-010 | Partition scaling effectiveness is source-dependent. |
| MP-FIND-011 | Retention deletes records without resetting offsets; existing groups resumed successfully. |
| MP-FIND-012 | Cluster identity, topic names, test data and committed offsets survived a controlled broker restart. |

## Director's Commentary — Installing versus engineering infrastructure

I could have installed Kafka, published Hello World and moved on. The harder question was whether the infrastructure I was building actually reflected the data I had spent the previous days studying. A partition is not just a unit of parallelism; it is also a boundary around ordering. That matters when an update changes the state of an order book rather than merely recording a transaction.

**Why not just add more partitions?** I had to distinguish a distribution problem from a hot-key problem. More partitions can separate competing products, but they cannot divide a single product's workload while retaining the same simple ordering contract. The source semantics determine which optimizations are safe.

**What did the expired test records teach me?** My first instinct could have been to recreate the topic. Instead, I treated the unexpected result as an experiment. The records were gone, but the offsets were not. That distinction made retention and consumer recovery much more concrete than reading about them in documentation.

**What does a successful restart actually prove?** It proves a specific recovery behavior under specific conditions. It does not prove high availability or exactly-once processing. I want to be able to explain the boundary of every claim I make about this system.

**Engineering rule: Design for the semantics of the workload, and validate the guarantees rather than assuming them from the technology.**

## Next steps and limitations

Integrate Python producers with compatible keyed partitioning, explicit routing, delivery handling and coordinated size limits. Benchmark live and replay workloads, then implement Flink stateful processing and checkpoint recovery. The single broker is not highly available; abrupt crashes, container replacement, disk failure, full-size limit tests, sustained throughput and end-to-end exactly-once behavior remain untested. Topic names were verified after restart, not every configuration override. MP-001 and source sequence validation remain open.

[Day 03 — Step-by-step recipe]({{ '/recipes/day-03-kafka-infrastructure/' | relative_url }})
