---
layout: page
title: "Day 04 — Engineering Findings and Producer Observability"
permalink: /benchmarks/day-04-producer-observability/
---

## Findings Summary

| ID | Title | Finding |
|---|---|---|
| [MP-FIND-013](#mp-find-013) | Listener Address Consistency | Advertised listener addresses influence client connectivity behavior. |
| [MP-FIND-014](#mp-find-014) | Infrastructure Configuration and Persistent Identity | Listener configuration can change without replacing persistent broker identity. |
| [MP-FIND-015](#mp-find-015) | Connectivity Versus Producer Readiness | Metadata access does not establish immediate publishing readiness. |
| [MP-FIND-016](#mp-find-016) | Enqueue Success Versus Delivery Success | Local enqueue operations are distinct from acknowledged deliveries. |
| [MP-FIND-017](#mp-find-017) | Historical Data as Regression Infrastructure | Historical captures provide realistic, reusable routing validation datasets. |
| [MP-FIND-018](#mp-find-018) | Source-Dependent Processing Cost | Message structure influences application processing cost. |
| [MP-FIND-019](#mp-find-019) | Cold-Start Latency Distortion | Initialization can substantially distort producer latency measurements. |
| [MP-FIND-020](#mp-find-020) | Stable Producer Flow | The baseline producer sustained the tested paced workload without queue saturation. |
| [MP-FIND-021](#mp-find-021) | Independent Callback Servicing | Producer statistics remain observable during periods without publishing. |
| [MP-FIND-022](#mp-find-022) | Layered Latency Observability | Broker RTT and application delivery latency describe different scopes. |
| [MP-FIND-023](#mp-find-023) | Live Source-to-Kafka Integration | The reusable ingestion architecture supports live Exchange data. |
| [MP-FIND-024](#mp-find-024) | Live Order Book Transport | The same architecture supports large snapshots and incremental updates. |
| [MP-FIND-025](#mp-find-025) | Concurrent Multi-Source Ingestion | Independent heterogeneous producers can share the baseline Kafka infrastructure. |

---

## MP-FIND-013 — Listener Address Consistency
{: #mp-find-013}

### Finding

Kafka advertised listener addresses affect the network addresses selected by clients after initial connection.

### Experimental Evidence

The initial Python AdminClient connection using localhost:9092 produced four IPv6 connection-refused warnings before successfully retrieving metadata.

After changing the external advertised listener to 127.0.0.1:9092, metadata retrieval completed without those warnings.

### Interpretation

The broker was available, but client address resolution introduced unnecessary failed connection attempts.

### Architectural Implication

Use explicit, consistent listener addresses appropriate to each network environment.

---

## MP-FIND-014 — Infrastructure Configuration and Persistent Identity
{: #mp-find-014}

### Finding

Broker listener configuration can be modified independently of persistent Kafka identity.

### Experimental Evidence

Before and after the listener configuration change, the broker reported the same cluster ID:

```text
5L6g3nShT-eMCtK--X86sw
```

All seven existing topics remained available, with unchanged partition counts.

### Interpretation

The configuration change preserved existing Kafka metadata and persistent storage.

### Architectural Implication

Infrastructure configuration changes should preserve persistent volumes unless a deliberate data reset is required.

---

## MP-FIND-015 — Connectivity Versus Producer Readiness
{: #mp-find-015}

### Finding

Successful broker metadata retrieval does not establish immediate producer publishing readiness.

### Experimental Evidence

Producer initialization successfully retrieved cluster metadata but reported:

```text
Failed to acquire idempotence PID
Broker: Coordinator load in progress: retrying
```

A subsequent readiness message was acknowledged on partition 3, offset 6, with a reported delivery latency of 556.80 ms.

### Interpretation

Network connectivity, metadata availability, and idempotent producer initialization represent distinct readiness conditions.

### Architectural Implication

Publishing readiness should be established through acknowledged delivery rather than connectivity alone.

---

## MP-FIND-016 — Enqueue Success Versus Delivery Success
{: #mp-find-016}

### Finding

A successful producer enqueue operation does not establish successful Kafka delivery.

### Experimental Evidence

The initial KafkaSink integration test published 300 synthetic records.

| Metric | Before flush | After flush |
|---|---:|---:|
| Enqueued | 300 | 300 |
| Delivered | 0 | 300 |
| Pending | 300 | 0 |
| Failed | 0 | 0 |
| Rejected | 0 | 0 |

Final reported session duration was approximately 0.64 seconds.

### Interpretation

The asynchronous producer accepted records into its local queue before delivery callbacks established acknowledgment.

### Architectural Implication

Maintain separate enqueue, delivery, failure, and pending counters. Graceful shutdown must resolve outstanding deliveries.

---

## MP-FIND-017 — Historical Data as Regression Infrastructure
{: #mp-find-017}

### Finding

Historical market data captures provide reusable validation datasets for subsequent pipeline components.

### Experimental Evidence

The routing implementation was validated against two previously captured datasets.

| Metric | Exchange | Advanced |
|---|---:|---:|
| Input messages | 57,611 | 102,906 |
| Market records | 39,610 | 102,005 |
| Operational records | 18,001 | 901 |
| DLQ records | 0 | 0 |
| Payload mismatches | 0 | 0 |
| Timestamp mismatches | 0 | 0 |
| Source mismatches | 0 | 0 |

Observed six-partition distributions:

```text
Exchange:
[2022, 2630, 5232, 26298, 0, 3428]

Advanced:
[16007, 10836, 32451, 31799, 0, 10912]
```

Both distributions matched the Day 03 partitioning model.

The routing unit test suite also passed all 25 tests.

### Interpretation

Realistic historical data can validate source-specific behavior without depending on current market conditions.

### Architectural Implication

Retain representative historical captures for regression testing, replay, and future pipeline validation.

---

## MP-FIND-018 — Source-Dependent Processing Cost
{: #mp-find-018}

### Finding

Application processing cost depends on source message structure as well as message count.

### Experimental Evidence

| Metric | Exchange | Advanced |
|---|---:|---:|
| Messages validated | 57,611 | 102,906 |
| Validation duration | 0.633s | 1.942s |
| Reported validation rate | 91,055.81 MPS | 52,989.26 MPS |

The Advanced Trade validator processes nested event structures and larger source payloads.

### Interpretation

The observed validation rates differ substantially between source datasets.

These measurements include dataset reading, parsing, routing, and validation overhead. They do not isolate the cost of MessageRouter itself.

### Architectural Implication

Future performance analysis should consider payload size, nested event count, and price-level update volume rather than relying exclusively on messages per second.

---

## MP-FIND-019 — Cold-Start Latency Distortion
{: #mp-find-019}

### Finding

Producer initialization can substantially distort short-duration latency measurements.

### Experimental Evidence

A paced experiment used a five-second warmup phase followed by a 30-second measurement phase, both targeting 200 messages per second.

| Metric | Warmup | Measurement |
|---|---:|---:|
| Messages | 1,000 | 6,000 |
| Mean delivery latency | 39.180 ms | 9.956 ms |
| p50 | 10.042 ms | 10.008 ms |
| p95 | 289.949 ms | 10.525 ms |
| p99 | 489.681 ms | 10.612 ms |
| Maximum | 544.685 ms | 54.099 ms |

The median remained approximately constant, while p99 decreased by approximately 97.8%.

### Interpretation

Startup-related effects disproportionately influenced the upper latency percentiles.

The experiment did not isolate the individual causes of initialization latency.

### Architectural Implication

Separate cold-start and steady-state measurements when conducting future system-level performance experiments.

---

## MP-FIND-020 — Stable Producer Flow
{: #mp-find-020}

### Finding

The baseline producer configuration supported the tested paced workload without observed queue saturation.

### Experimental Evidence

During the 30-second measurement phase:

- Target publishing rate: 200 MPS.
- Messages published: 6,000.
- Observed publishing rate: approximately 200 MPS.
- Sampled pending counts: 2, 2, 2, 2, 2, 1.
- Mean delivery latency: 9.956 ms.

Across the complete warmup and measurement run:

| Metric | Result |
|---|---:|
| Enqueued | 7,000 |
| Delivered | 7,000 |
| Failed | 0 |
| Rejected | 0 |
| Pending after shutdown | 0 |
| Queue-full events | 0 |
| Backpressure waiting | 0 seconds |

A Little's Law estimate gives approximately two outstanding messages at the measured rate and mean delivery latency, consistent with the sampled pending counts.

### Interpretation

The producer demonstrated stable behavior at the tested workload.

This is not a saturation test, maximum-throughput measurement, or rigorous time-weighted queue analysis.

### Architectural Implication

Retain the current producer configuration as the functional baseline. Defer further capacity characterization until downstream components are operational.

---

## MP-FIND-021 — Independent Callback Servicing
{: #mp-find-021}

### Finding

Producer callback servicing can continue independently of incoming market traffic.

### Experimental Evidence

Following the paced publishing experiment, the producer remained idle for 12 seconds while the polling task continued running.

Native statistics callbacks increased from three to four during the idle period.

No additional messages were published, and pending deliveries remained at zero.

### Interpretation

Producer observability does not need to depend exclusively on incoming source messages.

### Architectural Implication

Maintain an independent producer polling lifecycle so delivery callbacks and statistics remain serviceable during quiet periods.

---

## MP-FIND-022 — Layered Latency Observability
{: #mp-find-022}

### Finding

Application delivery latency and broker round-trip time represent different measurement scopes.

### Experimental Evidence

The paced producer experiment reported:

| Metric | Result |
|---|---:|
| Steady-state application mean delivery latency | 9.956 ms |
| Steady-state application p95 | 10.525 ms |
| Latest native broker RTT mean | 1.143 ms |
| Latest native broker RTT p95 | 1.655 ms |
| Latest native broker RTT samples | 1,009 |

The native statistics and application latency measurements do not necessarily cover identical observation windows.

### Interpretation

Application delivery latency includes producer-side behavior beyond the broker request-response interval.

The difference cannot be attributed to a specific processing stage without additional instrumentation.

### Architectural Implication

Retain both measurement layers and avoid treating broker RTT as end-to-end processing latency.

---

## MP-FIND-023 — Live Source-to-Kafka Integration
{: #mp-find-023}

### Finding

The reusable ingestion architecture successfully transports live Coinbase Exchange market data.

### Experimental Evidence

A 30-second live capture reported:

| Metric | Result |
|---|---:|
| Products | 20 |
| Messages received | 2,587 |
| Messages acknowledged | 2,587 |
| Market records | 2,006 |
| Operational records | 581 |
| Match events | 983 |
| Ticker events | 1,003 |
| Last-match events | 20 |
| Failed | 0 |
| Pending | 0 |

An independent consumer retrieved three readable records with expected source envelopes and product keys.

Two ADA-USD records, one last_match and one ticker, shared trade ID 173252278 and sequence 18123398348.

### Interpretation

The live connector, router, and producer operate together successfully.

The consumer sample also demonstrates that different source message types can describe the same underlying trade.

### Architectural Implication

Preserve raw source semantics and perform trade-specific filtering and deduplication downstream.

---

## MP-FIND-024 — Live Order Book Transport
{: #mp-find-024}

### Finding

The shared ingestion architecture accommodates large state-initializing snapshots and incremental order book updates.

### Experimental Evidence

The standalone Advanced Trade integration session reported:

| Metric | Result |
|---|---:|
| Products initialized | 20 |
| Messages acknowledged | 4,168 |
| Order book records | 4,137 |
| Operational records | 31 |
| Snapshot events | 20 |
| Snapshot levels | 164,705 |
| Incremental events | 4,117 |
| Incremental price-level updates | 27,770 |
| Largest source message | 4,170,147 bytes |
| Serialized producer payload | 21,918,546 bytes |
| Failed | 0 |
| Pending | 0 |

An independent consumer retrieved five readable order book records, including snapshots and updates.

The consumed records had timestamps from an earlier retained session, so the sample does not independently verify the latest capture.

The requested 30-second capture produced a reported session duration of 40.08 seconds.

### Interpretation

Producer acknowledgments establish successful application-level publishing of the observed workload, including large snapshots.

Consumer output establishes readable order book transport, but not complete session-specific reconciliation.

The additional session duration may be associated with shutdown behavior; its cause remains unverified.

### Architectural Implication

Proceed with downstream stateful order book reconstruction using the existing transport configuration. Defer lifecycle timing and exhaustive integrity investigation.

---

## MP-FIND-025 — Concurrent Multi-Source Ingestion
{: #mp-find-025}

### Finding

Independent producers carrying heterogeneous live market workloads can operate concurrently against the same baseline Kafka infrastructure.

### Experimental Evidence

Both connectors were configured for 30-second captures.

| Metric | Exchange | Advanced | Combined |
|---|---:|---:|---:|
| Session duration | 30.29s | 30.27s | — |
| Messages received | 1,435 | 3,478 | 4,913 |
| Messages acknowledged | 1,435 | 3,478 | 4,913 |
| Market records | 854 | 3,447 | 4,301 |
| Operational records | 581 | 31 | 612 |
| Serialized bytes | 526,350 | 20,963,250 | 21,489,600 |
| Failed | 0 | 0 | 0 |
| Rejected | 0 | 0 | 0 |
| Pending | 0 | 0 | 0 |
| Queue-full events | 0 | 0 | 0 |

Advanced Trade initialized all 20 products, receiving 165,039 snapshot price levels and 20,322 incremental price-level updates.

Both sessions completed successfully.

An earlier concurrent test accidentally ran two Exchange connectors. Those producers collectively acknowledged 6,548 messages without reported failures, but may have introduced overlapping trade records into the retained Kafka dataset.

### Interpretation

The intended concurrent test establishes a functional multi-source ingestion baseline.

It does not establish maximum throughput, fault tolerance, exhaustive consumer integrity, or production readiness.

### Architectural Implication

The ingestion layer is ready for Apache Flink integration without further standalone producer experimentation.

Future performance and reliability investigations should evaluate the complete pipeline.
