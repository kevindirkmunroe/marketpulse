---
layout: page
title: "Day 09 — Director’s Commentary"
permalink: /color-journal/day-09/
---

## Establish Trust at the First Boundary

### The mental hurdle

By Day 08 I could watch market data flow through Grafana, and it would have been tempting to keep adding visible features. Instead, we deliberately went back to the beginning of the pipeline. A successful visualization can conceal invalid or incomplete inputs. The more downstream consumers we build, the more important a common ingestion contract becomes.

It was useful to start by inspecting the contracts we had already implicitly implemented in the Python router and the Java parser. A data contract does not magically appear when a schema file is created; the assumptions are already present. Writing them down, testing them against real data and enforcing them systematically is the improvement.

### Key Q&A insights

**“what is significance of 5000 messages/sec threshold”**

The number is a proposed replay-capacity planning target, not a Coinbase limit, observed incoming rate, or business service-level agreement. We set it as an exploratory threshold because a pipeline replaying stored data may need to catch up faster than the source produces new data. The earlier Level-2 profile averaged about 114.24 messages/s; at that illustrative rate a day's worth of messages would be about 9.87 million. At 5,000 messages/s a simple offline pass over that volume would take about 33 minutes; at the observed validation-only rate of 1,579.51 messages/s it would take roughly 104 minutes. Neither calculation is a full end-to-end replay benchmark.

The trade regression exceeded the target, but Advanced did not. I should not treat that as failure of the day's quality objectives, particularly when the observed Level-2 validation throughput is comfortably above the earlier observed live rates. Conversely, this offline measurement does not prove capacity under live sustained load or snapshot bursts. We have evidence to motivate profiling later, rather than an arbitrary reason to optimize now.

**“how do you know which partition DLQ offset is in”**

Kafka offsets are local to each partition. The output `market.dlq:0:3` means topic `market.dlq`, partition 0, next/end offset 3. In our development broker the DLQ had a single partition. The three direct fault tests therefore occupied offsets 0, 1 and 2. The later connector failure occupied offset 3; the new log-end offset was 4. The console consumer requested the known partition and starting offset, then printed the partition, offset and key alongside the payload.

If the topic had multiple partitions, I would have to examine each partition's baseline and end offsets (or the record's actual partition metadata). An offset alone does not identify a record across Kafka.

### Test counts and interpretation

My first isolated contract-suite run showed 42 tests. That was the new contract validator module by itself, not the entire project. The final comprehensive run collected 98 tests: the original 33 plus new contract and validated-router cases. Passing all of these protects the known behavior; it does not imply that every input or failure condition is covered.

### Lessons from the experiments

- A valid decimal representation is not the same as a valid financial value. A negative price could pass a parser and still poison an aggregate.
- Zero is not always a bad number. A zero execution size is invalid, but a zero Level-2 quantity is an instruction to remove that price level.
- A complete Level-2 snapshot and a one-level update are both one Kafka message. Message counts alone hide the computational and payload-size burden of initialization.
- Raw capture counts include everything that arrived and was recorded. A rejected, match-shaped payload may still appear in source profiling, but it must not appear in the normal trade topic. An acknowledged DLQ record is a successful transport delivery even though the application rejected the input.
- It is not enough to generate a DLQ object in a unit test. We read the records back from Kafka and verified their coordinates, payloads and original destination information. We also exercised the real Exchange connector's failure path, with a controlled WebSocket, instead of assuming cleanup would work because the happy path did.
- The independent cleanup blocks are valuable, but they do not create durability when the broker itself is down. Future recovery and fault-tolerance work must address that explicitly.

### Reflection

> This is a step that tends to be rushed through and bolted on after problems crop up in production, it is good we dedicated a day to ensure ingestion quality.

The point is not to bolt on a validator and declare the data perfect. The point is to make accepted-input assumptions explicit, prove compatibility against a known dataset, show what happens when an input breaks those assumptions, and preserve enough evidence to diagnose the failure. That is a useful engineering milestone even though it does not add another dashboard panel.

### Principle

**Establish data integrity before building systems that depend on it.**

*Editorial note: first-person connecting prose is reconstructed from the Day 09 conversation; the quoted questions and reflection are verbatim user statements.*
