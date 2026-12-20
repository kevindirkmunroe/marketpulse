---
layout: page
title: "Day 05 — Flink Stream Processing: Step-by-Step Guide"
permalink: /recipes/day-05-flink-stream-processing/
---

## Objective

Deploy Apache Flink and implement a Kafka-backed streaming application that produces ten-second trade counts grouped by product.

## Prerequisites

- Completed MarketPulse Kafka infrastructure.
- Working Coinbase Exchange Kafka producer.
- Docker and Docker Compose.
- Java 17 and Maven.
- Active Python virtual environment.
- Existing `marketpulse-network` Docker network.

All commands assume execution from the MarketPulse project root unless otherwise specified.

## Step 1 — Inspect the Development Environment

```bash
java -version
mvn -version
docker ps
docker stats --no-stream
docker network inspect marketpulse-network
```

Confirm Java 17, an operational Kafka broker and sufficient local resources.

## Step 2 — Configure Flink Infrastructure

Create `infrastructure/flink/docker-compose.yml`:

```yaml
name: marketpulse-flink

services:
  jobmanager:
    image: flink:2.1.0-scala_2.12-java17
    container_name: marketpulse-flink-jobmanager
    hostname: flink-jobmanager
    command: jobmanager
    ports:
      - "127.0.0.1:8081:8081"
    environment:
      FLINK_PROPERTIES: |
        jobmanager.rpc.address: flink-jobmanager
        jobmanager.memory.process.size: 1024m
        parallelism.default: 1
    mem_limit: 1280m
    networks:
      - marketpulse-network

  taskmanager:
    image: flink:2.1.0-scala_2.12-java17
    container_name: marketpulse-flink-taskmanager
    hostname: flink-taskmanager
    command: taskmanager
    depends_on:
      - jobmanager
    environment:
      FLINK_PROPERTIES: |
        jobmanager.rpc.address: flink-jobmanager
        taskmanager.memory.process.size: 1536m
        taskmanager.numberOfTaskSlots: 2
        parallelism.default: 1
    mem_limit: 1792m
    networks:
      - marketpulse-network

networks:
  marketpulse-network:
    external: true
```

Validate and start the infrastructure:

```bash
docker compose \
  -f infrastructure/flink/docker-compose.yml config

docker compose \
  -f infrastructure/flink/docker-compose.yml up -d
```

## Step 3 — Verify Cluster Availability

```bash
curl -s http://localhost:8081/overview | jq .
```

Expected initial configuration:

- One TaskManager.
- Two available task slots.
- Flink version 2.1.0.

The Flink dashboard is available at:

http://localhost:8081

On macOS, host suspension may interrupt Flink heartbeat communication. During active development, idle sleep can be temporarily prevented in a separate terminal:

```bash
caffeinate -i
```

This is a development workaround, not a production recovery strategy.

## Step 4 — Initialize the Maven Application

The Java application resides in `stream-processing`.

Configure `pom.xml` with the following dependency versions:

| Dependency | Version | Scope |
|---|---|---|
| flink-streaming-java | 2.1.0 | provided |
| flink-clients | 2.1.0 | provided |
| flink-connector-kafka | 5.0.0-2.1 | compile |
| flink-connector-base | 2.1.0 | compile |
| jackson-databind | 2.19.2 | compile |
| junit-jupiter | 5.13.4 | test |

Import the Jackson 2.19.2 BOM through Maven dependency management to align Jackson component versions.

Configure Java release 17 and the following build plugins:

- Maven Compiler Plugin 3.14.0.
- Maven Surefire Plugin 3.5.3.
- Maven Shade Plugin 3.6.0.

The Shade Plugin executes during packaging and includes a services resource transformer. Exclude dependency signature files from the shaded artifact.

Resolve dependencies:

```bash
cd stream-processing
mvn dependency:resolve
cd ..
```

## Step 5 — Implement the Kafka Source

Create the application entry point:

`src/main/java/com/marketpulse/jobs/TradeCountJob.java`

Configure the Kafka source:

```java
KafkaSource<String> source = KafkaSource.<String>builder()
        .setBootstrapServers("kafka:29092")
        .setTopics("market.raw.trades")
        .setGroupId("marketpulse-trade-count")
        .setStartingOffsets(OffsetsInitializer.latest())
        .setValueOnlyDeserializer(new SimpleStringSchema())
        .build();
```

Create the source stream using `WatermarkStrategy.noWatermarks()`.

Initially, print raw messages to validate connectivity.

The latest-offset initialization strategy intentionally excludes historical records when starting a fresh baseline application.

## Step 6 — Deserialize and Filter Trade Events

Implement the following classes:

| Class | Responsibility |
|---|---|
| TradeEvent | Typed market trade model |
| TradeEventParser | Envelope validation and deserialization |
| TradeEventFlatMap | Flink transformation and filtering |

The TradeEvent model contains:

- productId
- tradeId
- price
- size
- side
- eventTime
- ingestedAt

Represent price and size using `BigDecimal`.

The parser validates the schema version, source identifier and payload structure.

Only Coinbase `match` messages produce TradeEvent objects. Non-match message types are excluded.

Malformed qualifying messages fail explicitly rather than being silently discarded.

Integrate the parser:

```java
DataStream<TradeEvent> trades = messages
        .flatMap(new TradeEventFlatMap())
        .name("Parse and Filter Trades");
```

Implement and execute the eight parser unit tests.

## Step 7 — Implement Stateful Window Aggregation

Create the following additional classes:

| Class | Responsibility |
|---|---|
| TradeCount | Aggregate result model |
| TradeCountAggregate | Incremental counting |
| TradeCountWindowFunction | Attach window metadata |

The TradeCount model contains:

- productId
- windowStart
- windowEnd
- count

The aggregation function implements:

```java
AggregateFunction<TradeEvent, Long, Long>
```

Initialize the accumulator to zero, increment it for each qualifying trade, return the accumulator as the result and merge accumulators through addition.

The window function implements:

```java
ProcessWindowFunction<Long, TradeCount, String, TimeWindow>
```

Use the window context to attach start and end timestamps to the result.

Integrate the final processing graph:

```java
DataStream<TradeCount> tradeCounts = trades
        .keyBy(trade -> trade.productId)
        .window(
                TumblingProcessingTimeWindows.of(
                        Duration.ofSeconds(10)))
        .aggregate(
                new TradeCountAggregate(),
                new TradeCountWindowFunction())
        .name("10-Second Trade Count");

tradeCounts.print("COUNT");

env.execute("MarketPulse Trade Count");
```

Implement six aggregation unit tests covering initialization, single and multiple increments, result extraction, merging and independent accumulators.

Save all source files before building.

```bash
cd stream-processing
mvn clean package
cd ..
```

Expected result:

```text
Tests run: 14, Failures: 0, Errors: 0, Skipped: 0
BUILD SUCCESS
```

## Step 8 — Deploy and Validate the Application

List existing applications:

```bash
docker exec marketpulse-flink-jobmanager \
  /opt/flink/bin/flink list -r
```

Cancel the previous development application using its actual job identifier:

```bash
docker exec marketpulse-flink-jobmanager \
  /opt/flink/bin/flink cancel JOB_ID
```

Copy the newly built artifact using a distinct deployment filename:

```bash
docker cp \
  stream-processing/target/marketpulse-stream-processing-0.1.0-SNAPSHOT.jar \
  marketpulse-flink-jobmanager:/tmp/marketpulse-day05-step07.jar
```

Submit the application:

```bash
docker exec marketpulse-flink-jobmanager \
  /opt/flink/bin/flink run \
  -d \
  -c com.marketpulse.jobs.TradeCountJob \
  /tmp/marketpulse-day05-step07.jar
```

Confirm exactly one application is running:

```bash
curl -s http://localhost:8081/jobs/overview \
  | jq '.jobs[] | select(.state == "RUNNING")'
```

Retrieve the execution plan using the submitted job identifier:

```bash
curl -s "http://localhost:8081/jobs/JOB_ID/plan" \
  | jq '.plan.nodes[] | {description, parallelism}'
```

The plan must contain:

- Coinbase Kafka Source.
- Parse and Filter Trades.
- TumblingProcessingTimeWindows(10000).
- TradeCountAggregate.
- TradeCountWindowFunction.
- Print sink.

Do not begin ingestion until the correct execution graph and source initialization have been verified.

## Step 9 — Perform Live End-to-End Validation

Monitor fresh TaskManager output:

```bash
docker logs -f --tail 0 \
  marketpulse-flink-taskmanager
```

In a separate terminal, run an isolated ingestion session:

```bash
python -m ingestion.connectors.coinbase \
  --duration_seconds 30 \
  --kafka
```

Allow the final populated window to close after ingestion finishes.

Inspect the latest capture summary:

```bash
LATEST_SUMMARY=$(ls -t \
  data/raw/coinbase/*.summary.json | head -n 1)

cat "$LATEST_SUMMARY" | jq .
```

Retrieve the expected trade count:

```bash
jq '.event_types.match' "$LATEST_SUMMARY"
```

Determine the capture interval:

```bash
RAW_FILE="${LATEST_SUMMARY%.summary.json}.jsonl"

head -n 1 "$RAW_FILE" | jq '.ingested_at'
tail -n 1 "$RAW_FILE" | jq '.ingested_at'
```

Inspect aggregate output:

```bash
docker logs marketpulse-flink-taskmanager 2>&1 \
  | grep 'COUNT>' \
  | sed -E 's/.*windowStart=([^,]+).*count=([0-9]+).*/\1 \2/' \
  | awk '{counts[$1] += $2}
    END {
      for (window in counts)
        print window, counts[window]
    }' \
  | sort
```

Select only windows belonging to the isolated test session, accounting for processing-time boundaries and any consumption delay.

Sum the selected window counts and compare them with the source match count.

For the Day 05 experiment:

```text
Expected source matches: 270
Actual aggregate count: 270
Discrepancy: 0
```

Verify continued application availability:

```bash
curl -s http://localhost:8081/overview | jq .
```

## Troubleshooting

### Incorrect Execution Graph

If the application emits TRADE rather than COUNT output:

1. Inspect the saved Java source.
2. Inspect compiled bytecode using `javap`.
3. Inspect the shaded JAR.
4. Compare local and container artifact checksums.
5. Deploy using a distinct artifact filename.
6. Verify the execution graph before ingestion.

### Apparent Count Discrepancy

Verify that source and aggregate measurements refer to the same capture interval.

A thirty-second ingestion session can span four ten-second processing-time windows.

Do not interpret an incomplete log query as evidence of data loss.

### TaskManager Heartbeat Failure

Inspect Flink logs, container restart status and host power-management events.

Infrastructure recovery does not necessarily imply application recovery.

## Completion Criteria

- All fourteen unit tests pass.
- Correct execution graph deployed.
- Exactly one application running.
- Product-specific window results emitted.
- Ten-second window boundaries verified.
- Aggregate counts reconcile with source matches.
- Application remains running after ingestion stops.
