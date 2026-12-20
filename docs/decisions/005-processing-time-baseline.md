---
layout: page
title: "MP-ADR-005 — Processing-Time Aggregation Baseline"
permalink: /decisions/005-processing-time-baseline/
---

# MP-ADR-005 — Processing-Time Aggregation Baseline

**Status:** Accepted for the initial development baseline

**Date:** December 19, 2026

## Context

MarketPulse has established reliable live market-data ingestion and Kafka transport.

The next architectural requirement is to introduce stateful stream processing capable of producing derived analytical information.

Apache Flink supports multiple time semantics, state-management strategies, recovery mechanisms and execution configurations.

Introducing these capabilities simultaneously would increase implementation complexity and make it difficult to isolate correctness problems.

MP-ADR-004 establishes a baseline-first development philosophy: implement and validate the simplest functional configuration before investigating advanced behavior.

## Decision

The initial MarketPulse stream-processing application will use:

| Component | Decision |
|---|---|
| Processing Engine | Apache Flink 2.1.0 |
| Input Topic | market.raw.trades |
| Offset Initialization | Latest |
| Event Selection | Coinbase match messages |
| Partitioning Key | Product identifier |
| Window Type | Tumbling |
| Window Duration | 10 seconds |
| Time Semantics | Processing time |
| Aggregation | Incremental trade count |
| Parallelism | 1 |
| Output | Console |
| Checkpointing | Deferred |
| Deduplication | Deferred |

Processing-time windows are selected as an implementation baseline, not as the final time semantics for financial analytics.

The initial application will count qualifying messages rather than assert unique trade identity.

## Alternatives Considered

### Event-Time Processing

Assign source event timestamps and introduce watermarks during the initial implementation.

This provides more appropriate semantics for market-time analytics but introduces additional concerns involving timestamp extraction, out-of-order events, late arrivals and idle partitions.

Deferred until the baseline is established.

### Immediate Persistent Analytical Output

Write aggregate results directly to a downstream analytical database.

This would introduce storage configuration, schema design and sink-delivery behavior before independently validating stream-processing correctness.

Deferred to the storage integration phase.

### Immediate Recovery Configuration

Introduce checkpointing, restart strategies and recovery tests during initial implementation.

These capabilities are necessary for production reliability but would expand the initial validation scope.

Deferred until the functional application is established.

## Consequences

### Benefits

- Minimal initial implementation complexity.
- Straightforward numerical reconciliation.
- Independent validation of parser and aggregation logic.
- Observable execution graph.
- Clear reference behavior for subsequent enhancements.
- Reduced local infrastructure requirements.

### Limitations

- Window assignment depends on processing time rather than market event time.
- Replaying the same source data may produce different window assignments.
- Historical Kafka records are excluded by fresh latest-offset initialization.
- Duplicate qualifying messages contribute to aggregate counts.
- Application state is not protected through configured checkpoint recovery.
- Console output is not a durable analytical result.
- Single parallelism does not establish scalability.

## Validation

The baseline implementation passed fourteen unit tests.

A live capture containing 270 qualifying match messages produced four populated processing-time windows whose counts summed to exactly 270.

The application remained running after ingestion completed.

This establishes functional numerical consistency for the observed experiment.

## Revisit Criteria

Revisit this decision when introducing:

- Market-time analytical requirements.
- Historical replay.
- Late-event handling.
- Application recovery guarantees.
- Durable analytical output.
- Parallel execution and workload scaling.

## Related Decisions

- MP-ADR-001 — Source Scope.
- MP-ADR-003 — Kafka Partitioning.
- MP-ADR-004 — Baseline-First Development.

## Related Findings

- MP-FIND-026 — Infrastructure Recovery vs. Application Recovery.
- MP-FIND-028 — End-to-End Numerical Reconciliation.
- MP-FIND-029 — Build Success vs. Deployment Correctness.
- MP-FIND-030 — Temporal Scope of Reconciliation.
