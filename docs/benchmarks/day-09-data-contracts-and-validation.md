---
layout: page
title: "Day 09 — Data Contracts and Validation: Engineering Findings"
permalink: /benchmarks/day-09-data-contracts-and-validation/
---

## Scope and evidence

Local MarketPulse development environment: 2019 Intel MacBook Pro, Python 3.14.2, pytest 9.2.0, Kafka 3.9.1. Work culminated December 28, 2026 Pacific time; broker evidence timestamps are UTC. Evidence below is transcribed from the supplied terminal logs and source snippets. The CSV and JSONL artifacts are curated evidence, not original full capture files or rerun benchmarks. Distinguish raw messages, nested price-level records, eligible live match events, and successful Kafka deliveries.

| ID | Finding |
|---|---|
| [MP-FIND-059](#mp-find-059) | Implicit Data Contracts |
| [MP-FIND-060](#mp-find-060) | Message Structure Versus Business Semantics |
| [MP-FIND-061](#mp-find-061) | Explicit Contract Enforcement |
| [MP-FIND-062](#mp-find-062) | Structural Validity Versus Financial Validity |
| [MP-FIND-063](#mp-find-063) | Cross-Language Representation Compatibility |
| [MP-FIND-064](#mp-find-064) | Historical Contract Compatibility |
| [MP-FIND-065](#mp-find-065) | Source-Specific Representation Semantics |
| [MP-FIND-066](#mp-find-066) | Context-Dependent Financial Constraints |
| [MP-FIND-067](#mp-find-067) | Nested Contract Compatibility |
| [MP-FIND-068](#mp-find-068) | Computational Cost of Data Quality |
| [MP-FIND-069](#mp-find-069) | Nested Error Localization |
| [MP-FIND-070](#mp-find-070) | Unified Failure Representation |
| [MP-FIND-071](#mp-find-071) | Failure-Path Cleanup Independence |
| [MP-FIND-072](#mp-find-072) | Automated Contract Regression Protection |
| [MP-FIND-073](#mp-find-073) | Behavioral Compatibility Through Differential Testing |
| [MP-FIND-074](#mp-find-074) | Source-Dependent Validation Capacity |
| [MP-FIND-075](#mp-find-075) | Live Validated Ingestion Reconciliation |
| [MP-FIND-076](#mp-find-076) | Live Nested Contract Enforcement |
| [MP-FIND-077](#mp-find-077) | Initialization-Dominated Validation Workload |
| [MP-FIND-078](#mp-find-078) | Concurrent Validated Ingestion |
| [MP-FIND-079](#mp-find-079) | Diagnostic Preservation Across Failure Boundaries |
| [MP-FIND-080](#mp-find-080) | Invalid Data Isolation |
| [MP-FIND-081](#mp-find-081) | Controlled Fail-Fast Behavior |
| [MP-FIND-082](#mp-find-082) | Diagnostic Delivery During Application Failure |
| [MP-FIND-083](#mp-find-083) | Observation Versus Acceptance Metrics |

## MP-FIND-059 — Implicit Data Contracts
{: #mp-find-059}

**Finding.** The existing system depends on important data assumptions even before formal schema files exist.

**Evidence.** At the start of Day 09, `data-lake/schemas` contained only a placeholder. MessageRouter constructs a version-1 envelope and routes Exchange match/ticker/last_match by product ID, operational records by source, Advanced Level-2 by a single product ID across the nested events. It checks event type and presence/shape sufficiently for routing, not all required fields. The Java TradeEventParser checks envelope/source/selected payload fields, filters non-match events, requires an integral signed-long trade ID, and parses price/size as BigDecimal. It does not by itself require positive financial values or validate timestamp formats.

**Implication.** Make implicit producer/consumer assumptions explicit at the boundary; preserve the consumer's defensive checks.

## MP-FIND-060 — Message Structure Versus Business Semantics
{: #mp-find-060}

**Finding.** JSON structure and representation alone cannot assure financial meaning.

**Evidence.** A valid observed SOL match contained price `"59.91"` and size `"2.50375563"`. A deliberately corrupted variant with trade_id as a string, price as a JSON number, side unknown and invalid time produced four structural issues: schema_type twice, schema_enum and schema_format. A negative decimal string has the same JSON type as a positive decimal string.

**Implication.** Separate schema checks from financial and representation rules. Collect diagnostics and avoid mutating input to force acceptance.

## MP-FIND-061 — Explicit Contract Enforcement
{: #mp-find-061}

**Finding.** A shared versioned envelope plus source-specific contracts centralize acceptance rules.

**Evidence.** The first two Draft202012 schema meta-validation checks passed for the envelope and Exchange trade. The completed implementation selected contracts per source and type/channel, adding known ticker, operational and nested Level-2 structures. An observed routed SOL envelope passed with no issues. ContractValidator checks schema structure, date-time formats and semantic rules.

![Contract hierarchy and source dispatch.]({{ '/assets/images/day-09/contract-hierarchy.svg' | relative_url }})

**Implication.** Schema changes are explicit and testable; additional properties can be preserved without relaxing known-field requirements. Error-channel shapes remain provisional until enough real examples are collected.

## MP-FIND-062 — Structural Validity Versus Financial Validity
{: #mp-find-062}

**Finding.** Finite, positive trade price and size are separate from syntactic validity.

**Evidence.** Twelve trade semantic probes passed. Negative/zero price and size failed with semantic_decimal_out_of_range; NaN/Infinity failed with semantic_non_finite_decimal; malformed and underscore decimal strings failed with semantic_invalid_decimal. Valid values, small positive size and scientific notation passed. A float trade ID failed with semantic_integer_representation.

**Implication.** Use exact Decimal arithmetic and representation checks before financial values reach downstream aggregation. A valid observed value is not automatically within all future storage precision and scale limits.

## MP-FIND-063 — Cross-Language Representation Compatibility
{: #mp-find-063}

**Finding.** Two numerically equivalent JSON representations may behave differently in different runtimes.

**Evidence.** Trade price supplied as a JSON numeric literal was rejected; price as a decimal string was accepted. Python Decimal accepts underscore-separated digits, which the contract rejects for interoperability. JSON Schema integer validation treats mathematically integral numbers as integers, so the validator explicitly rejected float trade IDs and schema version 1.0. The Java parser requires textual price/size and a true integral JsonNode convertible to long.

![Representative numeric acceptance and rejection examples.]({{ '/assets/images/day-09/numeric-representation.svg' | relative_url }})

**Implication.** Preserve representations and enforce the consumer contract, not just equal numeric values. Decimal exponent and scale boundaries should be tested end to end in later work.

## MP-FIND-064 — Historical Contract Compatibility
{: #mp-find-064}

**Finding.** The Exchange contracts accepted all recorded source message families in the Day 08 capture.

| Event type | Count |
|---|---:|
| match | 6,787 |
| last_match | 20 |
| ticker | 6,807 |
| heartbeat | 5,976 |
| subscriptions | 1 |
| **Total accepted** | **19,591** |

**Evidence.** Direct validation reported zero rejected messages and zero errors. File: `data/raw/coinbase/events_20261226_212622_787777.jsonl`.

**Implication.** The gate is compatible with this corpus. last_match and ticker are valid market-topic records but must not be counted as new executed trades by the downstream match-only job.

## MP-FIND-065 — Source-Specific Representation Semantics
{: #mp-find-065}

**Finding.** Not all timestamp and event conventions are shared between sources.

**Evidence.** An observed Exchange last_match timestamp was 2026-12-26T21:24:46.415791Z versus ingestion at 21:26:23.996022 UTC, about 97.58 seconds later. An Advanced heartbeat's `current_time` included a Go-style monotonic suffix (e.g. `+0000 UTC m=+166881.282777680`), whereas the outer `timestamp` used ISO-style UTC. The source uses `bid` and `offer`, not `ask`.

**Implication.** Validate the actual documented/observed source representations; avoid imposing arbitrary freshness or timestamp transformations without a separate time-semantics decision.

## MP-FIND-066 — Context-Dependent Financial Constraints
{: #mp-find-066}

**Finding.** Zero quantity means different things in executed trade and order-book messages.

**Evidence.** A real SOL update included price_level `"50.65"` and new_quantity `"0"`. Eleven price-level probes passed: zero and positive quantity accepted, negative/non-finite quantity rejected, zero/negative/numeric price rejected, bid/offer accepted, ask and invalid timestamps rejected.

![Zero trade size versus zero order-book quantity.]({{ '/assets/images/day-09/quantity-semantics.svg' | relative_url }})

**Implication.** Level-2 updates represent state changes; zero quantity removes a level. Executed trade size must be positive. A generic positive-number rule would reject legitimate order-book state changes.

## MP-FIND-067 — Nested Contract Compatibility
{: #mp-find-067}

**Finding.** Deep validation accepts the observed Level-2 corpus without flattening or rewriting messages.

| Profile metric | Observed |
|---|---:|
| l2_data messages | 102,005 |
| Snapshot events | 23 |
| Update events | 101,982 |
| Subscription messages | 2 |
| Heartbeats | 899 |
| Bid price-level records | 385,172 |
| Offer price-level records | 419,042 |
| Total price-level records | 804,214 |
| Empty updates / missing update fields | 0 / 0 |
| Total accepted messages | 102,906 |
| Total rejected messages | 0 |

**Evidence.** Direct validation of `data/raw/coinbase_advanced/events_20261212_062906_887429.jsonl` reported 65.15 s and 1,579.51 messages/s. The historical profile and results are in [historical contract evidence]({{ '/assets/data/day-09/historical-contract-validation.csv' | relative_url }}).

**Implication.** Validate every nested price level while retaining the original message. Accepting repeated historical snapshots does not establish correct reconstruction, sequence continuity or deduplication.

## MP-FIND-068 — Computational Cost of Data Quality
{: #mp-find-068}

**Finding.** Nested Level-2 validation is materially more computationally expensive than routing-only inspection.

**Evidence.** The direct validator processed the Advanced corpus at 1,579.51 messages/s, or approximately 12,340 nested price-level records/s averaged across the measured pass. The earlier routing-only pass of the same historical corpus was approximately 52,989 messages/s (1.942 s). Both operations included file parsing; they perform different checks and are not controlled microbenchmarks. Compared with earlier live Level-2 profiling (114.24 average messages/s; 171.11 peak interval), the offline validation rate is roughly 13.8× and 9.2× respectively, not a live load test.

**Implication.** Measure before optimizing. The exploratory 5,000 messages/s replay target is not achieved on Advanced validation; prioritize explicit contracts over premature optimization unless real workload demands require a faster path. Track nested update throughput and message sizes in addition to messages/s.

## MP-FIND-069 — Nested Error Localization
{: #mp-find-069}

**Finding.** Diagnostics identify where a nested invalid value occurred.

**Evidence.** Seven container probes all passed: empty events, empty updates, unsupported event type, unsupported channel, negative sequence, missing quantity, invalid product ID. Negative quantity reported `$.payload.events[0].updates[0].new_quantity`; missing quantity reported a required-property violation at its containing object. The permanent suite also checked traversal of all price levels.

**Implication.** Precise JSON paths make invalid high-volume snapshots debuggable, avoiding a bare “invalid message” error without actionable context.

## MP-FIND-070 — Unified Failure Representation
{: #mp-find-070}

**Finding.** Routing and validation failures share a stable DLQ representation without changing successful message routing.

**Evidence.** Three local integration probes produced an unchanged valid SOL trade on market.raw.trades, an invalid price on market.dlq with original topic/key and structured error, and an unsupported event on market.dlq with original topic/key null. Rejection timestamp, source, failure stage, error code/path/message and raw payload are retained.

![Quality gate and standardized DLQ route.]({{ '/assets/images/day-09/ingestion-quality-boundary.svg' | relative_url }})

**Implication.** Wrap the existing router and preserve the distinction between inability to route and a known but invalid contract. Both classes of failures can be inspected in one diagnostic topic.

## MP-FIND-071 — Failure-Path Cleanup Independence
{: #mp-find-071}

**Finding.** Resource cleanup and session evidence must be attempted even after another cleanup operation fails.

**Evidence.** Both connector source snippets use nested try/finally: close file, signal and await polling task, flush the Kafka producer via asyncio.to_thread, then attempt profiler/summary output. KafkaSink.close checks both remaining unflushed queue entries and failed deliveries. The later controlled Exchange test verified observed cleanup and summary preservation on a validation exception.

**Implication.** Do not let a prior failure skip all subsequent cleanup. This does not prove every cleanup failure combination or broker outage; secondary exceptions can obscure the primary exception.

## MP-FIND-072 — Automated Contract Regression Protection
{: #mp-find-072}

**Finding.** Permanent unit cases turn one-off boundary probes into repeatable regression checks.

| Test module (final) | Passing cases |
|---|---:|
| test_contract_validator.py | 57 |
| test_latency_tracker.py | 8 |
| test_message_router.py | 25 |
| test_validated_router.py | 8 |
| **Total** | **98** |

**Evidence.** The original 33 passed; the initial isolated contract module passed 42 in 0.39 seconds. After further cases and wrapper tests, the final suite passed 98 in 0.36 seconds. No failures were reported. [Test-run evidence]({{ '/assets/data/day-09/unit-results.csv' | relative_url }}).

**Implication.** 65 additional test cases protect known desired behavior. Test count is not a measure of percent code coverage or complete correctness.

## MP-FIND-073 — Behavioral Compatibility Through Differential Testing
{: #mp-find-073}

**Finding.** Comparing old and new routing on identical archived inputs provides stronger behavioral assurance than comparing total accepted counts.

| Source | Input | Reference market / operational | Validated market / operational | Mismatches / rejects |
|---|---:|---:|---:|---:|
| Exchange | 19,591 | 13,614 / 5,977 | 13,614 / 5,977 | 0 / 0 |
| Advanced | 102,906 | 102,005 / 901 | 102,005 / 901 | 0 / 0 |
| **Total** | **122,497** | **115,619 / 6,878** | **115,619 / 6,878** | **0 / 0** |

**Evidence.** Both `validate_contract_regression` runs printed empty mismatches and rejection_errors maps. Results [CSV]({{ '/assets/data/day-09/historical-regression.csv' | relative_url }}). The check compares routing and preservation, not independent economic truth of source payloads.

![Historical differential regression.]({{ '/assets/images/day-09/historical-regression.svg' | relative_url }})

**Implication.** Keep the legacy implementation as the compatibility reference while introducing contract enforcement.

## MP-FIND-074 — Source-Dependent Validation Capacity
{: #mp-find-074}

**Finding.** Source families have distinct offline regression throughput.

| Workload | Time | Reported messages/s | Relative to 5,000 exploratory replay target |
|---|---:|---:|---:|
| Exchange | 3.048 s | 6,428.38 | 128.57% |
| Advanced | 69.459 s | 1,481.53 | 29.63% |

![Two measured rates against the exploratory replay target.]({{ '/assets/images/day-09/validation-throughput.svg' | relative_url }})

**Evidence.** Advanced's differential rate is approximately 4.34 times lower than Exchange's, reflecting different workloads; these tests include decoding, both routing paths and comparison work. Reported rates use unrounded internal elapsed time where available.

**Implication.** A replay goal is a capacity-planning assumption, not an external SLA. Direct Advanced validation's 1,579.51 messages/s and differential regression's 1,481.53 messages/s have different scopes; neither establishes live pipeline capacity.

## MP-FIND-075 — Live Validated Ingestion Reconciliation
{: #mp-find-075}

**Finding.** The independent Exchange session maintained existing message classification and delivered all observed records.

**Evidence.** Requested 30 s, measured 30.39 s. 1,261 observed/enqueued/delivered; 320 live matches, 340 tickers and 20 last_match count to 680 trade-topic messages. 580 heartbeats plus one subscription confirmation count to 581 operational messages. End-offset sums moved from 28,270 to 28,950 trades and 16,699 to 17,280 operational; both orderbook and DLQ unchanged. Average 41.50 messages/s, peak interval 48.45. Mean delivery latency 30.477 ms; p95 57.204 ms; zero failed/rejected/pending. Startup coordinator retry resolved; the final acknowledged counts are the reconciliation basis rather than the periodic native stats sample.

**Implication.** Schema enforcement did not introduce observed acceptance regressions in this capture. The topic name does not imply every record is a match.

## MP-FIND-076 — Live Nested Contract Enforcement
{: #mp-find-076}

**Finding.** Advanced nested contracts accept real initialization and incremental updates at the observed live workload.

**Evidence.** Independent Advanced capture requested 30 s and measured 40.14 s. 3,625 observed/enqueued/delivered; 3,594 orderbook (20 snapshots + 3,574 incremental messages); 31 operational (two subscriptions + 29 heartbeats); no DLQ. Offset sums moved 7,710 → 11,304 and 17,280 → 17,311. All 20 configured products initialized. Maximum payload was 4,342,480 bytes. Average 90.30 messages/s and peak 240.39; average incremental update rate 611.73/s and peak 1,702.31/s. Producer failures, rejects, pending, queue-full and backpressure wait were zero. The cause of the excess elapsed time was not isolated.

**Implication.** The tested schema handles substantial nested payloads in the live route. It does not prove all future message sizes fit broker limits, or that the source stream is complete and correctly synchronized.

## MP-FIND-077 — Initialization-Dominated Validation Workload
{: #mp-find-077}

**Finding.** Snapshot initialization dominates raw bytes and nested-record volume, but not message count.

| Independent Advanced workload | Snapshot contribution | Total | Snapshot share |
|---|---:|---:|---:|
| Messages | 20 | 3,625 | 0.55% |
| Nested price levels | 167,249 | 191,806 | 87.20% |
| Raw bytes | 18,119,925 | 21,305,799 | 85.05% |

![Snapshot contribution to message, level and byte totals.]({{ '/assets/images/day-09/snapshot-workload.svg' | relative_url }})

**Evidence.** The independent BTC snapshot contained 39,297 levels. Producer mean / p95 / max delivery latency was 16.816 / 36.030 / 2,509.771 ms. The concurrent Advanced run again had 20 snapshots, 167,287 snapshot levels and a maximum delivery latency of 2,769.303 ms; p95 was 30.057 ms. Snapshot bytes are source-profile totals, not broker storage bytes. Large messages and startup timing were observed, but the specific causes of the maximum latencies were not isolated.

**Implication.** Benchmark initialization separately from steady-state updates and avoid treating messages as uniformly costly units of work.

## MP-FIND-078 — Concurrent Validated Ingestion
{: #mp-find-078}

**Finding.** Both validated connectors delivered their entire captured workloads during an overlapping live experiment.

| Metric | Exchange | Advanced |
|---|---:|---:|
| Measured seconds | 30.30 | 30.29 |
| Messages observed and delivered | 1,451 | 3,090 |
| Market messages | 870 | 3,059 |
| Operational | 581 | 31 |
| Average messages/s | 47.88 | 102.02 |
| Peak interval messages/s | 53.45 | 199.94 |
| Average delivery ms | 25.440 | 15.365 |
| p95 delivery ms | 55.276 | 30.057 |
| Maximum delivery ms | 71.659 | 2,769.303 |
| Failed / rejected / pending | 0 / 0 / 0 | 0 / 0 / 0 |

**Evidence.** After both complete: 4,541 aggregate successful deliveries; end-offset deltas 870 raw trades, 3,059 orderbook, 612 operational and zero DLQ. The Advanced capture initialized all 20 products and processed 19,422 incremental updates. Start times differed by several seconds. The lower p95 values vs the independent captures do not establish that concurrency improves performance; input workloads differ. [Detailed live-capture evidence]({{ '/assets/data/day-09/live-captures.csv' | relative_url }}).

**Implication.** This is an overlapping happy-path validation, not a saturation test or exact combined rate measurement.

## MP-FIND-079 — Diagnostic Preservation Across Failure Boundaries
{: #mp-find-079}

**Finding.** DLQ records preserve sufficient information to distinguish and reproduce intentional failures.

**Evidence.** The three direct synthetic probes (run ID 5a79f6f5-b1fc-4153-ae03-189a5a2af1c2) enqueued and delivered three records, with zero failed/rejected/pending. They were then recovered from Kafka:

| Partition | Offset | Source | Failure stage | Error |
|---:|---:|---|---|---|
| 0 | 0 | coinbase_exchange | validation | semantic_decimal_out_of_range at $.payload.price |
| 0 | 1 | coinbase_advanced | validation | semantic_decimal_out_of_range at $.payload.events[0].updates[0].new_quantity |
| 0 | 2 | coinbase_exchange | routing | unsupported_exchange_event_type at $.payload |

Preserved original topics/keys were market.raw.trades/BTC-USD, market.raw.orderbook/BTC-USD, and null/null. Every record had original payload, original ingestion timestamp, rejection timestamp, schema version and synthetic test metadata. The direct probe session lasted 0.614 s; mean delivery was 536.551 ms over three samples, not a performance benchmark.

**Implication.** Verify a broker-read record, not merely a locally generated diagnostic object.

## MP-FIND-080 — Invalid Data Isolation
{: #mp-find-080}

**Finding.** In the tested experiments, application-rejected records moved only the DLQ log end.

| Phase | Trades Δ | Orderbook Δ | Operational Δ | DLQ Δ | Total Δ |
|---|---:|---:|---:|---:|---:|
| Exchange independent | 680 | 0 | 581 | 0 | 1,261 |
| Advanced independent | 0 | 3,594 | 31 | 0 | 3,625 |
| Concurrent | 870 | 3,059 | 612 | 0 | 4,541 |
| Direct synthetic probes | 0 | 0 | 0 | 3 | 3 |
| Connector fail-fast probe | 0 | 0 | 0 | 1 | 1 |
| **Total** | **1,550** | **6,653** | **1,224** | **4** | **9,431** |

![All four live captures reconcile; four synthetic messages are isolated.]({{ '/assets/images/day-09/live-reconciliation.svg' | relative_url }})

**Evidence.** Compare the complete [per-partition end offsets]({{ '/assets/data/day-09/partition-offsets.csv' | relative_url }}) and [phase differences]({{ '/assets/data/day-09/reconciliation-by-phase.csv' | relative_url }}). Normal-topic aggregate end offsets after live ingestion: trades 29,820; orderbook 14,363; operational 17,923. Every one of these partition offsets remained unchanged across both fault tests. The DLQ end offset advanced 0 → 3 → 4.

**Implication.** Controlled rejection did not pollute the normal topics. End-offset deltas, producer receipts and selective DLQ readback establish count reconciliation for this broker/time interval; they do not prove global exactly-once semantics.

## MP-FIND-081 — Controlled Fail-Fast Behavior
{: #mp-find-081}

**Finding.** A controlled connector failure stops downstream consumption and preserves the raw invalid observation.

**Evidence.** `python -m tests.integration.test_connector_failure` exercised the real Exchange stream function using a controlled WebSocket and temporary raw sink. The first synthetic match had a negative price; a later sentinel was not consumed. The expected RuntimeError reported the validation error at $.payload.price. The test asserted WebSocket lifecycle, fail-fast, FileSink close, original raw record and failure summary. Actual summary: one observed message, 291 raw payload bytes, capture_completed=false, subscriptions_confirmed=false. Test run ID d45c95c1-8437-4431-9aef-88f97bdcc25b.

![Injected invalid input and connector cleanup flow.]({{ '/assets/images/day-09/connector-fail-fast.svg' | relative_url }})

**Implication.** Failure is visible instead of silently advancing the stream. The test does not demonstrate recovery/resubscription or Advanced's corresponding runtime failure path.

## MP-FIND-082 — Diagnostic Delivery During Application Failure
{: #mp-find-082}

**Finding.** An application-level exception can coexist with a successful diagnostic delivery to a healthy broker.

**Evidence.** Controlled fail-fast summary: one enqueued, one delivered, zero failed/rejected/pending on market.dlq; 634 serialized bytes, producer duration 0.144 s and delivery latency 11.397 ms. Recovered partition 0 offset 3 contained the synthetic negative-price record with its run metadata and intended market.raw.trades/BTC-USD destination. Normal topic partition offsets did not change. The four observed diagnostic records are preserved in [DLQ readback evidence]({{ '/assets/data/day-09/dlq-records.jsonl' | relative_url }}); [failure delivery metrics]({{ '/assets/data/day-09/failure-tests.csv' | relative_url }}).

![DLQ partition 0 contains the direct probes and the connector failure at successive offsets.]({{ '/assets/images/day-09/dlq-offsets.svg' | relative_url }})

**Implication.** Application rejection is not a producer rejection. Verify broker acknowledgements and consumer readback; a real broker outage requires separate failure-handling tests.

## MP-FIND-083 — Observation Versus Acceptance Metrics
{: #mp-find-083}

**Finding.** Source profiling and acceptance counters answer different questions and must not be conflated.

**Evidence.** The controlled fail-fast experiment's profiler counted one market event and one match (it observes original input before validation); the Kafka summary had one acknowledged DLQ record and no trade-topic deliveries. Across the four successful live runs 9,427 observed/enqueued/delivered records split into 1,550 raw trade-topic messages, 6,653 orderbook and 1,224 operational. The 1,550 trade-topic messages include 735 actual match events. The two live Advanced sessions contained 40 snapshots and 334,536 snapshot levels plus 43,979 incremental updates.

**Implication.** Separate source traffic, contract acceptance, application rejection, transport success, and analytical eligibility. A rejected match-shaped input is not a valid trade observation. Raw capture and profiling are not a substitute for independent financial reconciliation.

## Evidence index

All files in this index are transcribed or derived from supplied session results, not full original captures. The DLQ JSONL encloses the original broker-consumed values in topic/partition/offset/key/value objects; all four are deliberately synthetic.

| Evidence file | Purpose |
|---|---|
| [Historical contract validation]({{ '/assets/data/day-09/historical-contract-validation.csv' | relative_url }}) | Event-family counts and nested sides |
| [Historical regression]({{ '/assets/data/day-09/historical-regression.csv' | relative_url }}) | Same-corpus routing comparison and timing |
| [Final and intermediate unit results]({{ '/assets/data/day-09/unit-results.csv' | relative_url }}) | Test scope, count and elapsed |
| [Live capture measurements]({{ '/assets/data/day-09/live-captures.csv' | relative_url }}) | Source distributions, payload/level counts, producer metrics and filenames |
| [Partition log-end offsets]({{ '/assets/data/day-09/partition-offsets.csv' | relative_url }}) | Six phases, every partition |
| [Phase reconciliation]({{ '/assets/data/day-09/reconciliation-by-phase.csv' | relative_url }}) | Topic deltas |
| [DLQ records]({{ '/assets/data/day-09/dlq-records.jsonl' | relative_url }}) | Actual four synthetic diagnostic records, transcribed |
| [Failure-test metrics]({{ '/assets/data/day-09/failure-tests.csv' | relative_url }}) | Producer acknowledgement counts and evidence coordinates |

The source summary files for the live experiments are referenced in the live-capture CSV. Their full originals remain in the project's `data/raw/coinbase/` and `data/raw/coinbase_advanced/` directories.

[Journal]({{ '/devlog/2026/12/28/data-contracts-and-validation.html' | relative_url }}) · [Recipe]({{ '/recipes/day-09-data-contracts-and-validation/' | relative_url }}) · [ADR]({{ '/decisions/009-ingestion-boundary-contract-enforcement/' | relative_url }}) · [Director's Commentary]({{ '/color-journal/day-09/' | relative_url }})
