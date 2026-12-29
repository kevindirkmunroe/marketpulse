---
layout: page
title: "ADR-009 — Ingestion Boundary Contract Enforcement"
permalink: /decisions/009-ingestion-boundary-contract-enforcement/
---

**Status:** Accepted for the local MarketPulse development pipeline  
**Date:** December 28, 2026 (Pacific time)

## Context

Day 08 demonstrated capture through analytical visualization. The existing router creates versioned Kafka envelopes but only checks enough information to select a topic and key. The Java consumer also checks representation; neither routing nor deserialization establishes financial validity. Level-2 snapshots and updates are deeply nested and have different quantity semantics from trades. Deferring quality enforcement to Flink or ClickHouse would allow invalid records into normal topics and couple defect detection to downstream consumers.

We also need raw observations for debugging and future replay. Validation must not alter existing successful routing or obscure why a message was rejected.

## Decision

- Adopt explicit version-1 JSON Schema Draft 2020-12 contracts for the common envelope and source-specific payloads. Store schemas in `data-lake/schemas/v1/`. Allow additional properties under the current contract without coercing known fields.
- Perform structural validation first, with date-time format checking enabled, then semantic validation using finite exact decimal values, appropriate sign constraints, and explicit integral representation checks where required.
- Keep MessageRouter as the reference routing implementation. Wrap it with ValidatedRouter, using ContractValidator and one standardized dead-letter builder. Valid messages retain their original topic, key, timestamps and payload.
- Preserve raw decoded input before routing. In Kafka-enabled mode publish only valid messages to normal topics. Send invalid messages to `market.dlq`, keyed by source, with stage, original destination if known, structured error paths and original payload.
- Fail fast on the first rejected message in a connector session. Attempt independent cleanup (file close, polling stop, Kafka flush and summary preservation) rather than silently proceed with an unreliable stream.
- Preserve downstream defensive parsing; source contracts do not remove the need to check consumer-specific assumptions.

![Accepted and rejected routes through the ingestion boundary.]({{ '/assets/images/day-09/ingestion-quality-boundary.svg' | relative_url }})

## Alternatives considered

| Alternative | Trade-off |
|---|---|
| Keep only implicit source and consumer checks | Minimal code, but failures surface late and inconsistently |
| Validate only in downstream jobs | Consumers can enforce local needs; normal topics still contain poison messages |
| Repair or drop invalid values in the connector | Maintains availability at the expense of evidence or financial correctness |
| Quarantine rejected record and continue | May suit independent stateless events, but a missing Level-2 update can compromise state; requires explicit recovery policy |
| Validate and quarantine, then fail fast | Chosen: makes the defect visible early, preserves evidence, and avoids silently advancing the stream |
| Introduce a schema registry immediately | Useful for multi-team negotiation and compatibility enforcement; local versioned files are sufficient for this prototype |

## Consequences and limitations

Consumers obtain a clearer and narrower data contract. Failure handling is consistent across routing/validation and both source families. The wrapper introduces measurable per-message cost, especially for snapshots. The Advanced differential regression achieved 1,481.53 messages/s vs 6,428.38 for Exchange. This is enough to continue local experimentation, not proof of a production SLO. The exploratory 5,000 messages/s replay target remains unmet for Advanced.

Fail-fast trades availability for explicit failure visibility. A connector may stop on a source change or malformed business value; restarting it safely, recovering order-book state, and deciding whether to skip or replay are not implemented by this decision. A DLQ enqueue is not equivalent to broker delivery; always inspect the final acknowledged-delivery counts. Cleanup is attempted even on failures, but broker outage, timeout and secondary cleanup-error behavior need further testing.

Raw file-only capture remains as-observed. Malformed JSON and failures before the router are outside the demonstrated boundary. Known contract version does not establish external-source completeness, freshness, order, uniqueness, downstream precision or exactly-once delivery. Version migrations and remote schema registry governance remain future work.

## Verification

- 98 passing unit tests.
- Historical differential regression across 122,497 messages with no rejection or mismatch.
- Four live captures with 9,427 acknowledged records; all normal-topic offset deltas reconcile and live DLQ stays at zero.
- Three direct synthetic DLQ probes and one controlled Exchange connector failure: actual broker offsets 0–3 on DLQ partition 0; normal topics remain unchanged.

[Journal]({{ '/devlog/2026/12/28/data-contracts-and-validation.html' | relative_url }}) · [Recipe]({{ '/recipes/day-09-data-contracts-and-validation/' | relative_url }}) · [Engineering findings]({{ '/benchmarks/day-09-data-contracts-and-validation/' | relative_url }})
