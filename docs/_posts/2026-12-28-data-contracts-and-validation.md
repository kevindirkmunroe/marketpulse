---
layout: post
title: "Day 09 — Data Contracts, Validation and Failure Isolation"
categories: [devlog]
permalink: /devlog/2026/12/28/data-contracts-and-validation.html
tags: [data-quality, json-schema, python, kafka, validation, dead-letter-queue, testing]
excerpt: "Introducing versioned source contracts, structural and financial validation, and standardized dead-letter records; validating 122,497 historical messages, reconciling 9,427 live deliveries, and proving controlled connector failure preserves diagnostics without contaminating normal Kafka topics."
---

## Objective

Day 08 completed a visible end-to-end analytical pipeline. Day 09 strengthens the beginning of that pipeline: the point at which external market data becomes an internal message that downstream systems can trust. The goal is to enforce explicit, versioned data contracts before accepted messages enter Kafka, while preserving original observations and any rejection diagnostics.

The work culminated on December 28, 2026 (Pacific time); the final test timestamps in UTC are December 29. The focus is ingestion quality, not a new analytics job. Kafka alone was needed for the live and fault-injection experiments; Flink, ClickHouse and Grafana were not required for these tests.

![Raw capture and profiling, routing, contract validation, normal topics and the DLQ failure path.]({{ '/assets/images/day-09/ingestion-quality-boundary.svg' | relative_url }})

*Figure 1. The quality gate is at the publication boundary. Raw capture remains a record of what arrived, whether or not the input is accepted.*

## 1. Audit the existing implicit contract

Before introducing another library or changing the routing behavior, inspect what the existing producer and consumer already assume. The baseline Python unit suite passed 33 tests. The schema directory contained only a placeholder, while the original MessageRouter chose a destination from the source and event type/channel, checked product identity and created a version-1 envelope. The Java TradeEventParser separately assumed a particular envelope, integral trade identifier and textual decimal fields. It ignored non-match events.

That is already a contract, but it is implicit and spread across components. For example, a price string of "-100.00" is syntactically compatible with Java BigDecimal but not a valid executed trade. A JSON number can be mathematically equivalent to a decimal string but fail the Java text-field requirement. Some source routing checks do not enforce required financial fields at all.

The existing local archive has two fields:

```json
{"ingested_at":"2026-12-26T21:26:24.135556+00:00","payload":{"type":"match","product_id":"SOL-USD","trade_id":368188810,"price":"59.91","size":"2.50375563","side":"buy","time":"2026-12-26T21:26:24.013547Z"}}
```

This is an abridged illustrative raw record from the observed SOL match. The Kafka envelope adds the source and explicit contract version without rewriting the payload:

```json
{
  "schema_version": 1,
  "source": "coinbase_exchange",
  "ingested_at": "2026-12-26T21:26:24.135556+00:00",
  "payload": {
    "type": "match",
    "product_id": "SOL-USD",
    "trade_id": 368188810,
    "price": "59.91",
    "size": "2.50375563",
    "side": "buy",
    "time": "2026-12-26T21:26:24.013547Z"
  }
}
```

## 2. Make the contract explicit

Use JSON Schema Draft 2020-12 for structure and Python Decimal for domain constraints. The contract hierarchy keeps common envelope fields separate from source-specific payload definitions. Schema version 1 remains the supported version; accepting previously valid input without altering its original envelope is a design requirement.

![Common envelope with Exchange-specific and Advanced Trade-specific payloads.]({{ '/assets/images/day-09/contract-hierarchy.svg' | relative_url }})

*Figure 2. Dispatch by source and event family; structural checks precede domain-specific semantic checks.*

| Contract family | Important rules |
|---|---|
| Envelope | Exact version 1; known source; date-time ingestion timestamp; object payload |
| Exchange trade | match / last_match; positive finite textual price and size; integer trade ID; buy/sell; product ID and event timestamp |
| Exchange ticker | Price and product identity; validate known optional fields when present |
| Exchange operational | Heartbeat, subscription confirmation, error |
| Advanced Level-2 | l2_data channel; timestamp, sequence, nonempty events and updates; snapshot/update; bid/offer |
| Advanced operational | Heartbeats, subscription map, error |

The contracts are permissive about additional fields so additive source metadata does not force a new version immediately. This does not imply that every future change is compatible.

The validator collected four simultaneous structural violations in a deliberately corrupted trade: a string trade ID, numeric price, unsupported side and malformed event timestamp. Each issue carries a stable code, JSON path and diagnostic message.

The next experiment tested 12 trade semantic cases. While JSON Schema can enforce string shape, financial meaning requires more than checking that a field is a string. Non-finite values, invalid strings, and zero or negative executed price/size are rejected. A mathematical integer written as a JSON float also fails the explicit representation check.

![Positive decimal strings and actual integer IDs versus numerics, NaN, infinity, underscores and floating-point IDs.]({{ '/assets/images/day-09/numeric-representation.svg' | relative_url }})

*Figure 3. Compatibility includes representation, not just mathematical value. Scientific notation is accepted, whereas underscore-separated numerals are rejected.*

### Different sources, different semantics

Level-2 data is not just another trade message. One WebSocket message can contain thousands of nested price-level records. Every nested entry must be checked. A valid order-book removal has quantity zero, while a trade with size zero is invalid.

![Trade size zero rejected versus Level-2 quantity zero accepted as a price-level removal.]({{ '/assets/images/day-09/quantity-semantics.svg' | relative_url }})

*Figure 4. Validation follows domain semantics, not a single global numeric rule.*

An Advanced source heartbeat also includes a nonstandard `current_time` string with a monotonic-clock suffix; the outer timestamp is the standard date-time field. This is why contracts must be derived from real source messages, not invented by extrapolating from another channel. A valid historical `last_match` can precede its ingestion timestamp significantly: one observed example was almost 98 seconds old. No arbitrary freshness limit was added.

The nested payload probes passed 11 price-level tests and seven container tests. The permanent suite additionally checked traversal of all price levels. Error paths identify the precise location, such as `$.payload.events[0].updates[0].new_quantity`.

## 3. Preserve compatibility with actual source data

Before placing validation in the live path, run the contracts against archived captures. The Exchange archive from Day 08 contained 19,591 messages, all accepted. The historical Advanced capture contained 102,906 messages, including 102,005 Level-2 messages (23 snapshots and 101,982 updates), two subscription messages and 899 heartbeats. All 804,214 nested price-level records were included in the profile; no empty update arrays or missing update fields were observed. Initial Advanced contract validation completed in 65.15 seconds at 1,579.51 messages/s.

A differential regression then compared the original MessageRouter and ValidatedRouter on the same captures, checking destinations, keys and envelope/payload preservation.

![Differential test of the legacy router and validated router on the same historical corpus.]({{ '/assets/images/day-09/historical-regression.svg' | relative_url }})

*Figure 5. The new quality gate introduced no observed routing or preservation differences for the captured corpus.*

| Historical source | Messages | Normal market topic | Operational | Rejected | Mismatches | Reported messages/s |
|---|---:|---:|---:|---:|---:|---:|
| Exchange | 19,591 | 13,614 | 5,977 | 0 | 0 | 6,428.38 |
| Advanced | 102,906 | 102,005 | 901 | 0 | 0 | 1,481.53 |
| **Total** | **122,497** | **115,619** | **6,878** | **0** | **0** | — |

![Differential validation rates for the two source captures compared with the exploratory 5,000 messages-per-second replay target.]({{ '/assets/images/day-09/validation-throughput.svg' | relative_url }})

*Figure 6. Nested order-book messages take more work. The offline regression includes reading, parsing, routing and preservation checks; its rate is not a sustained streaming capacity claim.*

The proposed 5,000 messages/s replay threshold is a planning target, not a requirement imposed by Coinbase. The Advanced workload did not meet that target, but it remains well above the observed average and interval peaks from the earlier Level-2 profiling experiment. Defer optimization until measured workload requirements make it necessary.

## 4. Introduce standardized failure handling

Rather than replace MessageRouter, add ValidatedRouter as a wrapper. If the original router succeeds, validate the existing envelope and publish it unchanged. If routing or validation fails, create one standardized dead-letter record:

- Contract version, source, original ingestion timestamp and rejection timestamp.
- Failure stage (`routing` or `validation`).
- Intended topic and key when known; null when routing could not determine them.
- Structured errors (code, path, message).
- The original payload, including any synthetic-test metadata.

The DLQ is keyed by source. The connectors enqueue a rejected record there and fail fast rather than continuing silently. Their nested cleanup blocks close the raw capture, stop polling, flush the Kafka producer and attempt to write the session summary. Raw observation counters are distinct from normal-topic acceptance.

The automated suite grew from **33 to 98 passing Python unit tests**. An intermediate run of 42 was just the first new contract-validator test module, not the total suite. The final run took 0.36 seconds, covering schema rules, domain checks, nested traversal, existing routing and latency behavior, and the validated routing wrapper.

## 5. Reconcile independent and concurrent live ingestion

Start the existing Kafka container and record the end offset of each partition before starting ingestion. The live captures below all requested 30 seconds. One Advanced run measured 40.14 seconds; the reason for the extra elapsed time was not isolated.

| Live experiment | Measured duration | Observed = delivered | Market topic | Operational | DLQ |
|---|---:|---:|---:|---:|---:|
| Exchange alone | 30.39 s | 1,261 | 680 | 581 | 0 |
| Advanced alone | 40.14 s | 3,625 | 3,594 | 31 | 0 |
| Exchange concurrent | 30.30 s | 1,451 | 870 | 581 | 0 |
| Advanced concurrent | 30.29 s | 3,090 | 3,059 | 31 | 0 |
| **Total** | — | **9,427** | **8,203** | **1,224** | **0** |

All four producer summaries reported zero failed, rejected and pending deliveries, zero queue-full events and zero recorded backpressure wait. The simultaneous run had a small start-time stagger, so adding the two whole-session average rates is not an exact combined instantaneous throughput measurement.

![Snapshots contribute a small fraction of messages but most nested levels and bytes in the independent Advanced run.]({{ '/assets/images/day-09/snapshot-workload.svg' | relative_url }})

*Figure 7. The independent Advanced capture contained just 20 snapshots, yet these accounted for about 87.2% of nested price-level records and 85.0% of captured payload bytes.*

Both Advanced sessions initialized all 20 products. The independent session had 167,249 snapshot levels and 24,557 incremental updates; the concurrent session had 167,287 snapshot levels and 19,422 incremental updates. Largest raw payloads were about 4.34 MB. Maximum delivery latency exceeded two seconds for each Advanced session, even as p95 delivery latency remained in tens of milliseconds. Initialization and large payloads merit separate measurement from steady-state incremental updates.

![Live reconciliation: 9,427 delivered messages split among three normal topics; separate fault tests add four DLQ records.]({{ '/assets/images/day-09/live-reconciliation.svg' | relative_url }})

*Figure 8. Topic-end-offset deltas confirm the four producer summaries. The 1,550 trade-topic messages include 735 actual match events; the topic is not exclusively trades.*

## 6. Exercise the failure path with real Kafka delivery

Happy-path acceptance is not sufficient. Run controlled synthetic messages through the validated router and KafkaSink, then read the broker records back. Three deliberately invalid inputs were quarantined:

| Partition | Offset | Experiment | Stage |
|---:|---:|---|---|
| 0 | 0 | Negative executed trade price | validation |
| 0 | 1 | Negative order-book quantity | validation |
| 0 | 2 | Unsupported Exchange event | routing |

All three were acknowledged by Kafka, and their payloads, original destination information and synthetic run identifiers were preserved. No normal-topic end offsets changed. This is a successful delivery of a rejected application message, not a Kafka producer rejection.

Then exercise the actual Exchange connector using a controlled WebSocket with an invalid trade followed by an unconsumed sentinel. The connector wrote the invalid first input to its temporary raw file, sent its diagnostic record to the real broker, raised the expected RuntimeError and ran cleanup. The persisted failure summary recorded one observed event, one DLQ delivery, no pending producer records, and `capture_completed: false`. The subscription-confirmation flag was also false. The second input was not processed.

![Failure path captures the invalid message, enqueues its DLQ record, stops consumption and attempts each cleanup operation.]({{ '/assets/images/day-09/connector-fail-fast.svg' | relative_url }})

*Figure 9. The connector's failure behavior was tested with the real Kafka sink; only the external WebSocket and temporary file destination were controlled.*

The single additional broker record was recovered at partition 0, offset 3. The DLQ end offset moved from 3 to 4, with all other partition offsets unchanged.

![Four synthetic DLQ records at offsets zero through three, with next append position four.]({{ '/assets/images/day-09/dlq-offsets.svg' | relative_url }})

*Figure 10. Kafka's log-end offset is the next position, not the offset of the most recent record. The full record identity includes topic, partition and offset.*

The [DLQ evidence]({{ '/assets/data/day-09/dlq-records.jsonl' | relative_url }}) preserves the four broker-consumed synthetic values and their coordinates. Their metadata explicitly identifies them as tests, not real market incidents.

## 7. Result and remaining boundaries

| Acceptance criterion | Result |
|---|---|
| Explicit versioned schema validation | Implemented and exercised |
| Financial and nested semantics | Positive/negative scenarios passed |
| Preserve previous routing/payload behavior | 122,497 historical inputs; zero observed mismatches |
| Independent and concurrent live publishing | 9,427 observed = delivered; zero live DLQ entries |
| Invalid input isolation and broker readback | Four intentionally rejected messages; normal topics unchanged |
| Controlled connector exception and cleanup | Exchange fail-fast experiment passed |
| Sustained replay capacity, broker outage recovery, end-to-end exactly-once | Not established |

A contract-valid message is not necessarily a complete, unique, timely or truthful market observation. Snapshot synchronization, gap detection, duplication, recovery, decimal precision limits, and downstream delivery semantics remain separate concerns. Malformed transport data that fails before routing is outside the demonstrated DLQ boundary. File-only archives remain raw. The controlled failure test exercised Exchange, not Advanced's connector lifecycle.

## 🎬 Director’s Commentary

> This is a step that tends to be rushed through and bolted on after problems crop up in production, it is good we dedicated a day to ensure ingestion quality.

Today is a deliberate investment in the trustworthiness of the foundation, before adding recovery mechanisms and historical storage. It was important to check that rejecting invalid input does not destroy diagnostic evidence and that the happy path remains compatible with earlier experiments.

**Principle: Establish data integrity before building systems that depend on it.**

See the [full Director's Commentary]({{ '/color-journal/day-09/' | relative_url }}) for my questions about the 5,000 messages/s benchmark and Kafka DLQ partitions.

## Supporting documentation

- [Day 09 implementation and verification recipe]({{ '/recipes/day-09-data-contracts-and-validation/' | relative_url }})
- [Day 09 engineering findings and evidence]({{ '/benchmarks/day-09-data-contracts-and-validation/' | relative_url }})
- [ADR-009 — Ingestion Boundary Contract Enforcement]({{ '/decisions/009-ingestion-boundary-contract-enforcement/' | relative_url }})
- [Day 09 — Establish Trust at the First Boundary]({{ '/color-journal/day-09/' | relative_url }})
- [Day 08 — Market Activity Visualization]({{ '/devlog/2026/12/25/market-activity-visualization.html' | relative_url }})
