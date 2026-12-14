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

## Engineering Findings

### Summary of Findings

| ID | Title | Finding |
|---|---|---|
| [MP-FIND-005](#mp-find-005--large-message-transport-integrity) | Large-Message Transport Integrity | Individual market data messages can exceed Kafka's default message size limits, requiring coordinated configuration across the messaging infrastructure. |
| [MP-FIND-006](#mp-find-006--hash-based-partition-distribution) | Hash-Based Partition Distribution | Deterministic hash-based partitioning does not guarantee uniform workload distribution or utilization of all available partitions. |
| [MP-FIND-007](#mp-find-007--multidimensional-workload-skew) | Multidimensional Workload Skew | Record count alone is insufficient to characterize streaming workload. Skew varies across message volume, payload size, snapshot levels and state mutations. |
| [MP-FIND-008](#mp-find-008--product-keyed-envelope-compatibility) | Product-Keyed Envelope Compatibility | Observed Advanced Trade market envelopes support product-keyed routing without fragmentation, enabling preservation of source metadata and per-product ordering. |
| [MP-FIND-009](#mp-find-009--hot-key-scaling-ceiling) | Hot-Key Scaling Ceiling | Increasing partition count cannot eliminate workload concentration caused by a dominant individual key while maintaining single-partition routing for that key. |
| [MP-FIND-010](#mp-find-010--source-dependent-partition-scaling) | Source-Dependent Partition Scaling | The effectiveness of increasing partition count depends on the workload distribution and semantics of the underlying data source. |
| [MP-FIND-011](#mp-find-011--retention-and-offset-continuity) | Retention and Offset Continuity | Kafka record retention, partition offset progression and consumer group positions are independent mechanisms. Record expiration does not reset partition offsets. |
| [MP-FIND-012](#mp-find-012--broker-restart-persistence) | Broker Restart Persistence | A controlled broker restart preserves cluster identity, retained application records and independently committed consumer offsets when persistent storage is correctly configured. |

The following findings emerged from controlled experiments using captured market data, Kafka command-line utilities, partition simulations, and broker restart testing. Each finding is supported by empirical observations and informs subsequent architectural decisions.

### MP-FIND-005 — Large-Message Transport Integrity

**Finding:** Individual market data messages can exceed Kafka's default message size limits, requiring coordinated configuration across the messaging infrastructure.

**Experimental evidence:**

During Day 02B, the Advanced Trade connector received a BTC-USD order book snapshot containing approximately 39,000 price levels. The snapshot was substantially larger than typical incremental order book updates.

A representative snapshot was extracted from the captured dataset and published to an isolated Kafka test topic without compression or fragmentation.

| Measurement | Result |
|---|---:|
| Original file size | 4,301,618 bytes |
| Consumed file size | 4,301,618 bytes |
| Kafka record payload | 4,301,617 bytes |
| Approximate payload size | 4.10 MiB |
| Binary comparison (`cmp`) | PASS |
| SHA-256 checksum comparison | PASS |

Both files produced the same SHA-256 checksum:

```text
2a4cb487de01f28841099e499a2c982cc8000183840fb024a79cd3e06bf66433
```

The record payload excludes the trailing newline used by the console producer and consumer.

**Interpretation:**

Although most incremental market messages are relatively small, initialization snapshots introduce a fundamentally different payload size requirement. Configuring Kafka based solely on average message size would leave the pipeline vulnerable to failures during order book initialization and recovery.

**Architectural implication:**

MarketPulse will initially preserve complete order book snapshots as individual Kafka records, with coordinated message-size allowances across producers, brokers, topics and consumers.

This experiment validates the transport integrity of one representative snapshot. It does not establish sustained large-message throughput or validate the full proposed 16 MiB application payload allowance.

---

### MP-FIND-006 — Hash-Based Partition Distribution

**Finding:** Deterministic hash-based partitioning does not guarantee uniform workload distribution or even utilization of all available partitions.

**Experimental evidence:**

A Kafka-compatible Murmur2 partition simulator was implemented and validated against actual Kafka producer behavior.

| Product key | Simulated partition | Observed Kafka partition |
|---|---:|---:|
| BTC-USD | 3 | 3 |
| ETH-USD | 2 | 2 |
| SOL-USD | 5 | 5 |

The simulator was subsequently applied to both 20-product market datasets using three, six and twelve partitions.

| Configured partitions | Occupied partitions | Empty partitions | Utilization |
|---:|---:|---:|---:|
| 3 | 3 | 0 | 100% |
| 6 | 5 | 1 | 83.3% |
| 12 | 9 | 3 | 75% |

In the six-partition configuration, seven products mapped to partition 2, six products mapped to partition 3, and no products mapped to partition 4.

Increasing the partition count to twelve resulted in three empty partitions: partitions 4, 7 and 10.

**Interpretation:**

Kafka's keyed partitioning algorithm provides deterministic routing, not workload-aware scheduling. Multiple product keys can hash to the same partition, while other partitions remain unused.

Furthermore, even an equal distribution of product keys would not necessarily produce an equal distribution of records or processing work because products exhibit different activity levels.

**Architectural implication:**

Partition count must not be treated as equivalent to effective processing parallelism. MarketPulse will monitor actual partition occupancy, workload distribution and consumer lag before introducing custom partition assignment strategies.

---

### MP-FIND-007 — Multidimensional Workload Skew

**Finding:** Partition workload skew depends on the measurement dimension. Record count alone is insufficient to characterize streaming workload.

**Experimental evidence:**

The six-partition Advanced Trade simulation processed:

- 102,005 market records.
- 101,865,436 bytes of reserialized market payloads.
- 188,666 cumulative snapshot price levels.
- 615,548 incremental price-level updates.

Partitions 2 and 3 exhibited the following workload characteristics:

| Metric | Partition 2 | Partition 3 |
|---|---:|---:|
| Records | 32,451 | 31,799 |
| Payload size | 33.41 MiB | 35.22 MiB |
| Snapshot price levels | 51,421 | 64,883 |
| Incremental updates | 230,606 | 232,716 |

Partition 2 received the greatest number of records. However, partition 3 received more bytes, more snapshot price levels and more incremental updates.

The maximum-to-mean workload ratios also differed by measurement dimension:

| Measurement | Maximum/mean |
|---|---:|
| Records | 1.91× |
| Payload bytes | 2.18× |
| Snapshot price levels | 2.06× |
| Incremental updates | 2.27× |

**Interpretation:**

A Kafka record is a transport unit, not necessarily a unit of computational work.

An Advanced Trade message may contain one price-level update, hundreds of incremental updates, or an entire order book snapshot containing tens of thousands of price levels.

Consequently, a partition receiving fewer Kafka records may still impose greater network, deserialization, state initialization or state mutation costs.

Snapshot price-level counts represent cumulative initialization work, not necessarily the number of simultaneously retained state entries.

**Architectural implication:**

MarketPulse will distinguish transport metrics from processing metrics. Future observability will include message rates, byte throughput, incremental update rates, snapshot initialization costs, consumer lag and processing latency.

Flink capacity planning must account for state mutations rather than relying exclusively on Kafka messages per second.

---

### MP-FIND-008 — Product-Keyed Envelope Compatibility

**Finding:** The observed Advanced Trade message structure is compatible with product-keyed Kafka routing without requiring source envelope fragmentation.

**Experimental evidence:**

The 20-product Advanced Trade capture contained 102,906 source messages.

The partition profiler identified the following:

| Measurement | Count |
|---|---:|
| Market envelopes | 102,005 |
| Skipped control and operational envelopes | 901 |
| Multi-product market envelopes | 0 |
| Incremental price-level updates | 615,548 |

Every observed market envelope contained data associated with a single product, even when the envelope contained multiple price-level updates.

The profiler was designed to detect envelopes containing events associated with multiple products. No such envelopes were encountered in this capture.

**Interpretation:**

The observed source message structure permits the entire market envelope to be published using its associated `product_id` as the Kafka record key.

This allows MarketPulse to preserve source timestamps, sequence metadata, snapshot boundaries and the relationship between updates contained within the original envelope.

Preserving product-level ordering is particularly important for order book reconstruction. For example, consider three successive updates to the same price level:

| Sequence | New quantity |
|---:|---:|
| 101 | 2.5 |
| 102 | 0 |
| 103 | 1.2 |

Processing these updates in sequence produces a final quantity of 1.2. Processing them in the order 101, 103, 102 produces a final quantity of zero, despite receiving every update.

Message completeness alone therefore does not guarantee state correctness.

**Architectural implication:**

MarketPulse will use `product_id` as the partition key and preserve complete source envelopes wherever possible.

However, the absence of multi-product envelopes in this experiment is an empirical observation, not a verified protocol guarantee. The producer must validate product association and explicitly handle unexpected envelope structures.

Kafka partition ordering also does not replace source sequence validation or order book recovery logic.

---

### MP-FIND-009 — Hot-Key Scaling Ceiling

**Finding:** Increasing the number of partitions cannot eliminate workload concentration caused by a dominant individual key while preserving single-partition routing for that key.

**Experimental evidence:**

The 20-product Coinbase Exchange dataset contained 39,610 market records, of which 24,734 belonged to BTC-USD.

BTC-USD therefore represented 62.44% of the observed market record workload.

The same dataset was simulated using three, six and twelve partitions.

| Partitions | Maximum partition records | Busiest partition share | Maximum/mean |
|---:|---:|---:|---:|
| 3 | 28,320 | 71.50% | 2.14× |
| 6 | 26,298 | 66.39% | 3.98× |
| 12 | 24,734 | 62.44% | 7.49× |

Increasing the partition count from three to twelve reduced the maximum partition workload by only 12.66%.

In the twelve-partition configuration, BTC-USD occupied partition 9 exclusively. Its workload of 24,734 records established the minimum possible maximum partition record count for this dataset under the current product-keyed routing constraint.

**Interpretation:**

Once the dominant product occupies a partition by itself, additional partitions cannot further distribute that product's workload without changing the partitioning strategy.

The theoretical lower bound on the busiest partition's workload is the workload of the busiest individual key.

The maximum-to-mean ratio also increased as partitions were added. This does not mean absolute workload increased. Rather, the average workload per configured partition decreased faster than the dominant partition's workload.

**Architectural implication:**

Adding partitions or consumers is not a universal solution to hot-key problems.

Potential future approaches include workload-aware partition assignment, dedicated processing resources for dominant products, and key salting for computations that can safely be decomposed and recombined.

Key salting is deferred because distributing a product's order book updates across multiple partitions would complicate ordering and state reconstruction.

---

### MP-FIND-010 — Source-Dependent Partition Scaling

**Finding:** The effectiveness of increasing partition count depends on the workload distribution and semantics of the underlying data source.

**Experimental evidence:**

The Exchange and Advanced Trade datasets contained the same twenty product identifiers but exhibited substantially different workload distributions.

| Product | Exchange market record share | Advanced incremental update share |
|---|---:|---:|
| BTC-USD | 62.44% | 23.71% |
| ETH-USD | 9.32% | 23.58% |
| SOL-USD | 8.25% | 4.36% |
| Remaining products | 19.99% | 48.34% |

Partition simulations produced the following maximum workloads:

| Partitions | Exchange records | Advanced incremental updates |
|---:|---:|---:|
| 3 | 28,320 | 318,688 |
| 6 | 26,298 | 232,716 |
| 12 | 24,734 | 193,996 |

Increasing the partition count from three to twelve reduced the busiest Exchange partition's record workload by 12.66%, compared with a 39.13% reduction in the busiest Advanced Trade partition's incremental update workload.

A further distinction emerged in the twelve-partition Advanced Trade simulation.

Partition 9 contained only BTC-USD, with 145,978 incremental updates. However, partition 8 became the busiest partition:

| Partition 8 product | Incremental updates |
|---|---:|
| ETH-USD | 145,171 |
| NEAR-USD | 35,619 |
| DOT-USD | 7,085 |
| FIL-USD | 6,121 |
| **Total** | **193,996** |

Unlike the Exchange simulation, the Advanced Trade workload had not yet reached its individual hot-key lower bound.

**Interpretation:**

Executed trade activity and order book mutation activity represent different market phenomena and generate different workload distributions.

The Exchange dataset exhibited a dominant individual product. The Advanced Trade dataset distributed activity more broadly across multiple products, allowing additional partitions to provide more meaningful workload redistribution.

These experiments compare different workload units captured during separate observation periods. They demonstrate differences in the observed datasets but do not establish a universal or causal relationship between the two sources.

**Architectural implication:**

MarketPulse will maintain separate raw trade and order book topics, allowing their partitioning, retention and processing strategies to evolve independently.

Six partitions per topic will remain the initial configuration under MP-ADR-003. This is a pragmatic development decision, not a measured throughput optimum.

---

### MP-FIND-011 — Retention and Offset Continuity

**Finding:** Kafka record retention, partition offset progression and consumer group positions are independent mechanisms.

**Experimental evidence:**

During preparation for the broker restart experiment, the original test messages expired under the test topic's one-hour retention policy.

The earliest available offsets were compared with the log-end offsets.

| Partition | Earliest offset | Log-end offset | Available records |
|---:|---:|---:|---:|
| 0 | 0 | 0 | 0 |
| 1 | 0 | 0 | 0 |
| 2 | 2 | 2 | 0 |
| 3 | 3 | 3 | 0 |
| 4 | 0 | 0 | 0 |
| 5 | 1 | 1 | 0 |

Although no original test records remained available, the partition offsets had not reset.

Rather than deleting and recreating the topic, its retention period was dynamically extended to 24 hours and six new records were published using the same product keys.

The new records received the following offsets:

| Product | Application sequence | Partition | Kafka offset |
|---|---:|---:|---:|
| BTC-USD | 4 | 3 | 3 |
| BTC-USD | 5 | 3 | 4 |
| BTC-USD | 6 | 3 | 5 |
| ETH-USD | 3 | 2 | 2 |
| ETH-USD | 4 | 2 | 3 |
| SOL-USD | 2 | 5 | 1 |

Both existing consumer groups, `marketpulse-test-analytics` and `marketpulse-test-archival`, were restarted without requesting consumption from the beginning of the topic.

Each independently consumed exactly six new records.

Subsequent consumer group inspection confirmed the following committed positions:

| Partition | Analytics offset | Archival offset | Log-end offset | Lag |
|---:|---:|---:|---:|---:|
| 0 | 0 | 0 | 0 | 0 |
| 1 | 0 | 0 | 0 | 0 |
| 2 | 4 | 4 | 4 | 0 |
| 3 | 6 | 6 | 6 | 0 |
| 4 | 0 | 0 | 0 | 0 |
| 5 | 2 | 2 | 2 | 0 |

**Interpretation:**

Kafka maintains three distinct logical positions:

- The log-start offset, representing the earliest available position.
- The log-end offset, representing the next append position.
- The committed consumer offset, representing a consumer group's recorded progress.

Retention advances the beginning of the available log without resetting its offset sequence.

In this experiment, both consumer groups had already consumed the expired records, allowing them to resume successfully when new records arrived.

A consumer that falls behind the log-start offset would encounter a different recovery scenario, potentially requiring an offset reset or replay from external storage. That scenario was not tested.

**Architectural implication:**

Kafka retention must be treated as a finite recovery window rather than permanent historical storage.

MarketPulse will eventually combine short-term Kafka retention with durable external archival storage. Monitoring must identify consumers approaching the limits of available retained history.

This finding emerged from an unexpected testing obstacle rather than a planned experiment. Investigating the expired records provided additional evidence about Kafka's underlying persistence model.

---

### MP-FIND-012 — Broker Restart Persistence

**Finding:** A controlled Kafka broker restart preserves cluster identity, retained application records and independently committed consumer group positions when persistent storage is correctly configured.

**Experimental evidence:**

Docker inspection confirmed that Kafka's data directory was backed by a writable named volume.

| Storage property | Value |
|---|---|
| Volume | `marketpulse_kafka-data` |
| Container mount | `/var/lib/kafka/data` |
| Storage driver | Local |
| Writable | Yes |

The broker was restarted using:

```bash
docker restart marketpulse-kafka
```

KRaft quorum inspection produced the following results:

| Metric | Before restart | After restart |
|---|---|---|
| Cluster ID | `5L6g3nShT-eMCtK--X86sw` | Unchanged |
| Leader ID | 1 | 1 |
| Leader epoch | 1 | 2 |
| Metadata high watermark | 13,158 | 14,207 |
| Controller voters | 1 | 1 |

The pre-restart metadata high watermark was recorded during the initial baseline inspection, before the additional retention experiment.

Following the restart, all seven previously known topics were present:

```text
__consumer_offsets
market.dlq
market.operational
market.raw.orderbook
market.raw.trades
market.test.large-message
market.test.messaging
```

A fresh console consumer retrieved all six retained test records. Their keys, payloads, partition assignments and offsets matched the pre-restart observations.

Both existing consumer groups retained their previously committed positions without consuming the records again.

| Persistence check | Result |
|---|---:|
| Cluster identity preserved | PASS |
| Topic names recovered | 7 of 7 |
| Retained test records recovered | 6 of 6 |
| Consumer partition offsets preserved | 12 of 12 |
| Analytics consumer group lag | 0 |
| Archival consumer group lag | 0 |

**Interpretation:**

The experiment demonstrates persistence across three layers of the messaging infrastructure:

1. Cluster metadata, including cluster identity and topic existence.
2. Application data, including retained records and their partition offsets.
3. Consumer progress, including independently committed group positions.

The leader epoch advanced from one to two, indicating a new leadership term while preserving the existing cluster identity.

The broker recovered its existing persisted state rather than initializing an empty messaging system.

**Architectural implication:**

MarketPulse can use Kafka as a persistent intermediary between independently operating ingestion, analytics and archival components.

However, this experiment validates a controlled restart of the existing container only. It does not establish resilience against abrupt process termination, container replacement, storage failure or broker loss.

The current single-broker, replication-factor-one deployment remains a development configuration with a single point of failure. End-to-end processing guarantees will require additional producer, Flink checkpointing and downstream persistence experiments.

## Director's Commentary — Installing versus engineering infrastructure

I could have installed Kafka, published Hello World and moved on. The harder question was whether the infrastructure I was building actually reflected the data I had spent the previous days studying. A partition is not just a unit of parallelism; it is also a boundary around ordering. That matters when an update changes the state of an order book rather than merely recording a transaction.

**Why not just add more partitions?** I had to distinguish a distribution problem from a hot-key problem. More partitions can separate competing products, but they cannot divide a single product's workload while retaining the same simple ordering contract. The source semantics determine which optimizations are safe.

**What did the expired test records teach me?** My first instinct could have been to recreate the topic. Instead, I treated the unexpected result as an experiment. The records were gone, but the offsets were not. That distinction made retention and consumer recovery much more concrete than reading about them in documentation.

**What does a successful restart actually prove?** It proves a specific recovery behavior under specific conditions. It does not prove high availability or exactly-once processing. I want to be able to explain the boundary of every claim I make about this system.

**Engineering rule: Design for the semantics of the workload, and validate the guarantees rather than assuming them from the technology.**

## Next steps and limitations

Integrate Python producers with compatible keyed partitioning, explicit routing, delivery handling and coordinated size limits. Benchmark live and replay workloads, then implement Flink stateful processing and checkpoint recovery. The single broker is not highly available; abrupt crashes, container replacement, disk failure, full-size limit tests, sustained throughput and end-to-end exactly-once behavior remain untested. Topic names were verified after restart, not every configuration override. MP-001 and source sequence validation remain open.

[Day 03 — Step-by-step recipe]({{ '/recipes/day-03-kafka-infrastructure/' | relative_url }})
