---
layout: page
title: "ADR-008 — Independent Analytical Serving"
permalink: /decisions/008-independent-analytical-serving/
---

**Status:** Accepted for local baseline, December 26, 2026.

## Context

Day 07 established composable, independently reconciled market activity aggregates in ClickHouse. Direct SQL and TaskManager logs validated the engineering path but required intimate knowledge of the pipeline. A consumer needs an independent analytical surface. The development machine has limited memory, and the project prioritizes a small happy-path configuration before optimizing.

## Decision

- Add Grafana 12.3.0 with ClickHouse plugin 4.26.0 on the existing shared network, with a localhost-only browser endpoint and its own named data volume.
- Query the existing ClickHouse `marketpulse.market_activity` MergeTree table directly using HTTP at `clickhouse:8123`. Introduce a dedicated database query principal separate from the Flink writer and Grafana administrator; grant only the needed SELECT access. Verify grants locally.
- Build one Market Activity dashboard with a shared time range and ten panels: four KPIs, two temporal charts, two cross-product summaries, a selected-product VWAP series and a normalized VWAP-position gauge. Use the selected product only where appropriate instead of duplicating dashboards per product.
- Keep authoritative financial computation and fixed-scale storage unchanged. Derive higher-level ratios in SQL, distinguish undefined from zero, and round or convert for visualization only. Compare normalized price ranges using bps; don't conflate them with returns or volatility.
- Continue local resource limits and the measured low-memory development override; defer deeper tuning until evidence warrants it.
- Maintain the Grafana UI configuration in a named volume, plus commit a reviewed dashboard export at `infrastructure/monitoring/grafana/dashboards/market-activity.json`. The export provides portability but is not automatic provisioning.
- Extend the repository's lifecycle scripts: start Kafka, ClickHouse, Flink and Grafana in that order with readiness checks. Shut down in reverse order without deleting named volumes. Keep job submission and ingestion separate.

![Independent serving path: ClickHouse persistence is the interface between streaming and visualization.]({{ '/assets/images/day-08/serving-architecture.svg' | relative_url }})

## Alternatives considered

| Alternative | Reason deferred |
|---|---|
| Custom React dashboard and API | Additional code, runtime and authentication surface before validating the desired analytical views. |
| Direct Kafka dashboard consumption | Repeats aggregations and couples visualization to raw streaming availability; historical query semantics become more complex. |
| New warehouse/export solely for dashboarding | The existing ClickHouse table already supports the required queries. |
| Fully provisioned dashboards and datasource from repository files | Manual setup plus persistent volume/export establishes the baseline; assess automated provisioning when onboarding or deployment makes it necessary. |

## Consequences

**Benefits.** Consumers can query historical data with no running streaming job. Adding charts does not change Flink's state or Kafka's topic contract. The same ten-panel dashboard can be used for a recorded capture and live activity. The existing data retention path is preserved.

**Costs and limitations.** Grafana adds a service, a persistent configuration store and access-control responsibilities. Presentation queries need reliable time semantics and defensive arithmetic. The synchronous sink and single-node stores are not high-availability or exactly-once infrastructure. Browser-local time filters need explicit verification. Chart precision does not substitute for decimal reconciliation. UI data is local development state, not an externally exposed production service.

## Evidence

Five-minute run: 19,591 Kafka deliveries, 6,787 eligible trades, 387 new analytical records, 20 distinct products, $2,387,021.10 session notional; no duplicate product/window keys observed. All five containers recreated, dataset fingerprint unchanged (91321326917154459), historical dashboard visible while Flink was idle. Only graceful recreation was tested, not failure recovery.

See [engineering findings]({{ '/benchmarks/day-08-market-activity-visualization/' | relative_url }}) and the [dashboard recipe]({{ '/recipes/day-08-market-activity-visualization/' | relative_url }}).
