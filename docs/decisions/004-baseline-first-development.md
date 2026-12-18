---
layout: page
title: "MP-ADR-004 — Baseline-First Development"
permalink: /decisions/004-baseline-first-development/
---

## Status

Accepted

## Date

December 17, 2026

## Context

MarketPulse is being developed as a multi-stage real-time market data engineering platform.

Its components include source ingestion, Kafka transport, Flink stream processing, analytical storage, machine learning, and observability.

Early development established several useful experimental findings concerning source workloads, partition distribution, message size, and producer behavior.

However, increasingly detailed component-level experimentation began to consume development time before the complete system existed.

Without downstream components, the practical consequences of many observed outliers and performance characteristics could not yet be evaluated.

## Decision

MarketPulse will adopt a baseline-first development methodology.

Each pipeline segment will initially be implemented using a reasonable, documented configuration sufficient to establish functional correctness and downstream compatibility.

The minimum necessary experiments will be conducted to establish a working happy path.

Extensive performance characterization, outlier investigation, capacity tuning, and resilience testing will generally be deferred until the complete pipeline exists.

## Development Sequence

```text
Functional component
        |
Minimal correctness validation
        |
Downstream integration
        |
End-to-end functional baseline
        |
System-level observation
        |
Targeted investigation
        |
Optimization and resilience
```

## Testing Policy

The methodology does not eliminate testing.

The following remain part of normal development:

- Unit tests.
- Integration tests.
- Basic functional smoke tests.
- Data correctness validation.
- Essential observability.
- Regression tests for established behavior.

Additional experimentation must address a specific engineering question whose answer influences an implementation or architectural decision.

## Investigation Criteria

An observed issue warrants immediate investigation when it:

1. Prevents successful component integration.
2. Threatens fundamental data correctness.
3. Creates silent data loss or corruption.
4. Invalidates a downstream architectural assumption.
5. Prevents establishment of the functional baseline.

Other observations should be documented and revisited when their consequences become measurable.

## Deferred Investigations

Examples of deferred work include:

- Maximum producer throughput.
- Detailed queue saturation behavior.
- Compression and batching optimization.
- Partition-count optimization.
- Extended latency characterization.
- Recovery-time benchmarking.
- Sustained workload testing.
- Comprehensive failure injection.

## Alternatives Considered

### Exhaustive Component Characterization

Fully investigate each component before beginning the next.

Advantages include detailed local understanding and early identification of component limitations.

Disadvantages include prolonged development, premature optimization, and difficulty establishing whether local findings materially affect the complete system.

### Minimal Implementation Without Testing

Build the entire pipeline without component-level validation.

This approach reduces initial development time but risks accumulating correctness defects and making integration failures difficult to diagnose.

### Baseline-First Development

Establish functional components with appropriate correctness tests, then investigate performance and resilience in system context.

This balances implementation progress with engineering rigor.

## Consequences

The project should reach an end-to-end functional baseline earlier.

Some known limitations will remain unresolved during initial development.

These limitations must be documented rather than silently ignored.

Instrumentation and historical datasets will be retained so that later investigations can be performed efficiently.

## Guiding Principle

Establish the happy path before investigating the outliers, unless an outlier threatens the correctness of the happy path.
