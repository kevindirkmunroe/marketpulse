---
layout: page
title: "Day 08 — Director’s Commentary"
permalink: /color-journal/day-08/
---

## 🎬 The Difference Between Having Data and Seeing Data

### The mental hurdle

Until Day 08, I could see that the pipeline was working by inspecting terminal output and querying ClickHouse. Today I could watch the activity rise in real time and begin to ask what was happening in the market. I did not have to change any of the existing financial calculations to achieve that. The separation between producing data and consuming it is starting to feel concrete.

The exercise also reminded me that a visualization layer can introduce its own correctness problems. I was looking at real data that I had already reconciled, yet Grafana showed zero trades. The issue turned out to be interpretation of the time range. The fact that a formatted timestamp looks correct is not enough: the numeric epoch is what determines which records a query actually selects.

### Key Q&A insights

**“is there a better way to share results besides cut-paste, which removes the formatting”**

Grafana's panel inspection/export feature offers CSV for tabular results, and a screenshot preserves the visualization and context. CSV export is useful for comparing counts and checking time bounds numerically. Formatted exports can round financial values, so I should keep the original raw data and SQL results as the accuracy reference.

**“Are the Market Activity Time Series on the same dashboard or new dashboard”**

The same dashboard. The KPI cards, timelines, concentration and range panels describe the same interval from different perspectives. The product variable lets me change the VWAP time-series view without making a separate dashboard for each asset. The whole-market panels remain conceptually separate from that selected-product view.

**“before step 7, briefly explain what bps is again”**

A basis point is one hundredth of a percentage point. One percent is 100 bps. Since price levels differ greatly across products, a relative high–low range is more useful for comparison than the absolute dollar difference. That does not make the range a measure of realized volatility or a prediction.

**“did you mean /infrastructure/monitoring/grafana/docker-compose.yml?”**

Yes. The actual repository path matters. Both lifecycle scripts must point to the Grafana Compose file under monitoring, and the shutdown order must remove Grafana before ClickHouse and Kafka. Kafka owns the shared network and goes down last.

**“I moved the saved market-activity.json to /grafana/dashboards, where is that json file referenced, I may have to update the reference to reflect the directory change”**

The saved export is not the running dashboard. Grafana stores the manually created dashboard in its persistent database in the named volume. The repository JSON is a portable representation for backup, import or future provisioning. Merely moving it into `infrastructure/monitoring/grafana/dashboards/` does not require a runtime path change; explicit provisioning would. The exported file is worth committing, but the credentials are not.

### Problems that taught me something

- A ClickHouse password change is not a Grafana administrator password change. The failed datasource handshake was resolved by choosing HTTP instead of Native on port 8123. Protocol selection matters even when network reachability is fine.
- Average trade value exposed two issues: `divideDecimal` requires Decimal operands, and an empty aggregate still needs a safe denominator. A missing average should not be represented as a real zero-dollar trade.
- The initial ClickHouse memory snapshot was higher than I expected for a small dataset. I chose a modest development configuration and moved on after observing about a 29% reduction. The remaining CPU usage is worth noting, but profiling internal background tasks can wait until it becomes a limiting factor.
- Observing the live dashboard change from 2,334 to 4,161 trades while average trade value also rose made it clear that count and notional measure different dimensions of the same activity. It was a useful observation, not evidence of an anomaly or a prediction.
- The most revealing lifecycle result was that I could shut down and recreate the streaming infrastructure, and the consumer could still see completed analytical results. The prior Flink session did not return automatically, but its finished output remained available.

### Principle

**A data platform becomes useful when its consumers can access and interpret its results independently of the processes that produce them.**

The happy-path vertical slice is now visible: capture, transport, computation, persistence, and consumption. The next steps can focus on data quality, recovery and an analytical use case without prematurely tuning every component.

*Editorial note: first-person commentary reconstructed from the Day 08 conversation; quoted questions are the actual questions posed during the session.*
