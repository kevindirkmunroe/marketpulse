---
layout: page
title: "Day 05 — Stream Processing Engineering Findings"
permalink: /benchmarks/day-05-stream-processing/
---

## Summary

| ID | Title | Finding |
|---|---|---|
| [MP-FIND-026](#mp-find-026) | Infrastructure Recovery vs. Application Recovery | Infrastructure can recover without restoring a failed streaming application. |
| [MP-FIND-027](#mp-find-027) | Independent Producer and Consumer Lifecycles | A persistent Flink consumer can process successive independently initiated ingestion sessions. |
| [MP-FIND-028](#mp-find-028) | End-to-End Numerical Reconciliation | The baseline streaming pipeline produced aggregate counts consistent with qualifying source messages. |
| [MP-FIND-029](#mp-find-029) | Build Success vs. Deployment Correctness | Successful compilation and unit testing do not establish that the intended execution graph is deployed. |
| [MP-FIND-030](#mp-find-030) | Temporal Scope of Reconciliation | Incorrect measurement boundaries can create apparent data loss in a numerically consistent pipeline. |

---

## MP-FIND-026 — Infrastructure Recovery vs. Application Recovery
{: #mp-find-026}

### Finding

Container availability, cluster availability and streaming application availability represent distinct operational conditions.

### Experimental Evidence

Two early Flink applications failed following TaskManager heartbeat timeouts.

Inspection of macOS power-management logs identified thirteen heartbeat-timeout episodes occurring within approximately one to two seconds of host wake transitions.

Container inspection reported:

| Component | Restarts | OOMKilled |
|---|---:|---|
| JobManager | 0 | false |
| TaskManager | 0 | false |

The TaskManager subsequently re-registered with the JobManager.

Following an application failure, the cluster reported one registered TaskManager, two available task slots and zero running applications.

### Interpretation

The infrastructure remained available or recovered following the interruption, while the streaming application remained failed.

The temporal relationship strongly implicates host suspension as the trigger for the heartbeat interruptions, although direct virtual-machine suspension instrumentation was not collected.

### Architectural Implication

Future observability must distinguish container health, cluster health and application health.

Application restart strategies and checkpoint-based recovery must be validated independently of infrastructure recovery.

For the local baseline, idle sleep prevention is sufficient as a temporary development mitigation.

---

## MP-FIND-027 — Independent Producer and Consumer Lifecycles
{: #mp-find-027}

### Finding

A persistent Flink application can consume data from successive independently initiated Kafka producer sessions.

### Experimental Evidence

Live market records were observed during separate ingestion sessions approximately four minutes apart.

| Observation | UTC Timestamp |
|---|---|
| First observed ingestion activity | Approximately 07:05:24 |
| Subsequent ingestion activity | Approximately 07:09:27 |

The Flink consumer processed subsequent market messages without a reported application redeployment between these sessions.

The final Day 05 experiment also confirmed that the application remained running after the ingestion producer stopped.

### Interpretation

The producer and consumer do not require synchronized application lifecycles.

Kafka provides a durable intermediate transport boundary, allowing the consumer to remain active during periods without producer activity.

This observation does not independently validate recovery from consumer failure or extended interruption.

### Architectural Implication

Ingestion and stream processing should remain independently deployable components.

Operational monitoring should distinguish producer inactivity from consumer failure.

---

## MP-FIND-028 — End-to-End Numerical Reconciliation
{: #mp-find-028}

### Finding

The baseline Kafka-to-Flink pipeline produced aggregate counts consistent with the number of qualifying live source messages.

### Experimental Evidence

Capture:

`events_20261220_081036_778513.summary.json`

| Metric | Result |
|---|---:|
| Capture Duration | 30.29 seconds |
| Source Messages | 1,161 |
| Kafka Enqueued | 1,161 |
| Kafka Delivered | 1,161 |
| Kafka Failed | 0 |
| Kafka Rejected | 0 |
| Kafka Pending | 0 |
| Raw Trade Topic Messages | 580 |
| Operational Topic Messages | 581 |
| Ticker Messages | 290 |
| Last-Match Messages | 20 |
| Qualifying Match Messages | 270 |

Observed aggregate results:

| Window Start (UTC) | Trade Count |
|---|---:|
| 08:10:30 | 23 |
| 08:10:40 | 26 |
| 08:10:50 | 139 |
| 08:11:00 | 82 |
| Total | 270 |

Expected count: 270.

Observed count: 270.

Aggregate discrepancy: zero.

Fourteen unit tests also passed without failures or errors.

### Interpretation

The experiment demonstrates numerical consistency across ingestion, Kafka delivery, semantic filtering and stateful aggregation.

The result does not establish individual record identity preservation. Equal aggregate counts cannot exclude compensating omissions and duplicates.

### Architectural Implication

Retain this implementation as the functional reference baseline for subsequent stream-processing enhancements.

Future correctness tests should extend aggregate reconciliation to product-level and individual-event reconciliation.

---

## MP-FIND-029 — Build Success vs. Deployment Correctness
{: #mp-find-029}

### Finding

Successful compilation and unit testing do not establish that the intended application graph is executing in the runtime environment.

### Experimental Evidence

The Maven build successfully compiled seven application classes and passed fourteen unit tests.

However, the submitted Flink application emitted TRADE records instead of COUNT results.

The deployed execution plan contained:

```text
Source: Coinbase Kafka Source
+- Parse and Filter Trades
   +- Sink: Print to Std. Out
```

Inspection of the saved Java source confirmed that the window aggregation was present.

Inspection of compiled bytecode confirmed references to:

- keyBy
- TumblingProcessingTimeWindows
- window
- aggregate
- COUNT

After deploying the artifact under a distinct filename, the execution plan contained:

```text
Source: Coinbase Kafka Source
+- Parse and Filter Trades

Window(
  TumblingProcessingTimeWindows(10000),
  ProcessingTimeTrigger,
  TradeCountAggregate,
  TradeCountWindowFunction
)
+- Sink: Print to Std. Out
```

### Interpretation

The initial runtime graph did not correspond to the intended application implementation.

The issue was isolated to the packaging or deployment boundary and resolved through explicit artifact deployment.

The exact stale-artifact mechanism was not conclusively established.

### Architectural Implication

Deployment validation must include inspection of the actual execution graph.

Use identifiable deployment artifacts and verify artifact identity when diagnosing deployment inconsistencies.

Unit tests, build verification and runtime verification should be treated as complementary validation layers.

---

## MP-FIND-030 — Temporal Scope of Reconciliation
{: #mp-find-030}

### Finding

Incorrect temporal boundaries in diagnostic queries can create apparent data loss even when aggregate results reconcile with source measurements.

### Experimental Evidence

The initial reconciliation query restricted Flink output to windows beginning during the 08:11 UTC minute.

| Initial Measurement | Count |
|---|---:|
| Expected Source Matches | 270 |
| Observed Aggregate Count | 82 |
| Apparent Discrepancy | 188 |

The capture filename subsequently established that ingestion began at approximately 08:10:36 UTC.

Expanding the reconciliation query revealed three additional populated windows:

| Window Start | Count |
|---|---:|
| 08:10:30 | 23 |
| 08:10:40 | 26 |
| 08:10:50 | 139 |
| Previously Excluded Total | 188 |

The complete aggregate count was 270.

### Interpretation

The apparent discrepancy resulted from the diagnostic query excluding valid window output.

Processing-time tumbling windows are aligned to clock boundaries rather than capture-session boundaries.

A capture lasting approximately thirty seconds can therefore contribute to four ten-second windows.

### Architectural Implication

Reconciliation procedures must establish the measurement interval before comparing counts.

Future instrumentation should introduce capture-session identifiers and explicit processing boundaries to reduce ambiguity during end-to-end validation.

No stream-processing configuration change was required to resolve this discrepancy.
