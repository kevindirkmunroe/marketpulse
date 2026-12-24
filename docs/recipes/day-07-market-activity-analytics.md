---
layout: page
title: "Day 07 — Market Activity Analytics"
permalink: /recipes/day-07-market-activity-analytics/
---

## Objective

Extend the working Day 06 trade-count vertical slice to describe both the number and economic size of trades and observed prices. Keep one live baseline, all regression tests, independent financial reconciliation, and simple SQL exploration. These are reference steps reconstructed from the successful session, not new application source files.

## 1. Start the infrastructure

From the repository root, with Docker Desktop running:

```bash
bash marketpulse_up.sh
docker stats --no-stream
curl -fsS http://127.0.0.1:8081/overview | jq .
```

The script brings up Kafka, ClickHouse and Flink in that order, checks readiness and leaves job submission and ingestion separate. The corresponding shutdown script brings down the services in reverse order without deleting persistent volumes. Use Bash for scripts with a Bash shebang rather than relying on the system's `sh`.

Initial state: one TaskManager, two available slots, zero running jobs. ClickHouse retained Day 06's 38 rows / 338 trades in `trade_counts`. Use existing environment variable configuration and never print the password. The named database and user are `marketpulse`.

## 2. Build the financial aggregation

Under `stream-processing/src/main/java/com/marketpulse/`, introduce these seven classes:

| Path | Responsibility |
|---|---|
| `model/MarketActivityAccumulator.java` | Incremental state: trade count, summed base and quote volume, min and max price |
| `aggregation/MarketActivityAggregate.java` | Flink AggregateFunction: create, add, getResult, merge |
| `model/MarketActivity.java` | Final window record with product, time bounds, five accumulated and two derived metrics |
| `aggregation/MarketActivityWindowFunction.java` | Attach key and window boundaries; finalize record |
| `sinks/ClickHouseMarketActivitySink.java` | Sink V2 writer factory |
| `sinks/ClickHouseMarketActivityWriter.java` | Decimal validation and HTTP INSERT |
| `jobs/MarketActivityJob.java` | Source, parser, keyed window, print and storage outputs |

Keep the existing `TradeEvent` and parser; only `match` envelopes are emitted. Parse price and size as BigDecimal from decimal strings, not from double.

![Accumulator lifecycle from events to incremental state to final record.]({{ '/assets/images/day-07/accumulator-lifecycle.svg' | relative_url }})

The accumulator starts with count zero, volume sums `BigDecimal.ZERO`, and null extrema. Flink calls `createAccumulator()` for new logical key/window state. The essential `add()` calculation (assuming the event and positive price and size have already been validated) is:

```java
acc.tradeCount++;
acc.baseVolume = acc.baseVolume.add(trade.size);
acc.quoteVolume = acc.quoteVolume.add(trade.price.multiply(trade.size));
acc.minPrice = acc.minPrice == null
        ? trade.price : acc.minPrice.min(trade.price);
acc.maxPrice = acc.maxPrice == null
        ? trade.price : acc.maxPrice.max(trade.price);
return acc;
```

`getResult()` returns the accumulator. `merge()` combines counts/sums and non-null extrema in a fresh accumulator; handle empty accumulators. The window function attaches the key and window start/end epoch milliseconds. The final record rejects empty aggregates and calculates:

```java
priceRange = maxPrice.subtract(minPrice);
vwap = quoteVolume.divide(baseVolume, 18, RoundingMode.HALF_UP);
```

Example: (price 100 × size 2), (102 × 1), (98 × 3) gives count 3, base volume 6, quote volume 596, min 98, max 102, range 4 and VWAP 99.333333333333333333.

## 3. Define the analytical schema

File: `analytics/clickhouse/002_create_market_activity.sql`.

```sql
CREATE DATABASE IF NOT EXISTS marketpulse;
CREATE TABLE IF NOT EXISTS marketpulse.market_activity
(
    product_id LowCardinality(String),
    window_start DateTime64(3, 'UTC'),
    window_end DateTime64(3, 'UTC'),
    trade_count UInt64,
    base_volume Decimal(38, 18),
    quote_volume Decimal(38, 18),
    min_price Decimal(38, 18),
    max_price Decimal(38, 18),
    price_range Decimal(38, 18),
    vwap Decimal(38, 18)
)
ENGINE = MergeTree
ORDER BY (product_id, window_start);
```

```bash
docker cp analytics/clickhouse/002_create_market_activity.sql \
  marketpulse-clickhouse:/tmp/002_create_market_activity.sql
docker exec -it marketpulse-clickhouse clickhouse-client \
  --user marketpulse --password --multiquery \
  --queries-file /tmp/002_create_market_activity.sql
docker exec -it marketpulse-clickhouse clickhouse-client \
  --user marketpulse --password --database marketpulse
```

```sql
SHOW TABLES;
DESCRIBE TABLE market_activity;
SHOW CREATE TABLE market_activity;
SELECT count() FROM market_activity;
SELECT count(), sum(trade_count) FROM trade_counts;
```

Observed: new table empty; old table unchanged (38, 338). Do not blindly truncate an existing live table. For later comparisons restrict queries to the intended run's window bounds.

## 4. Write precise decimals

Follow the Day 06 Sink V2 pattern: `createWriter(WriterInitContext)` returns the market activity writer. The writer reads `CLICKHOUSE_URL`, `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD` and uses Java 17 HttpClient with Basic authentication, a five-second connection timeout and a ten-second request timeout. Send synchronous POST; non-200 responses throw IOException. There is no buffered data to flush.

Validate the product ID against `[A-Z0-9]+-[A-Z0-9]+`, positive count, ordered time bounds, and financial decimals. Reject null or negative values, zero except for range, values requiring rounding at scale 18, or values whose precision after conversion exceeds 38. The following illustrates the decimal boundary after the null/sign checks:

```java
BigDecimal scaled = value.setScale(18, RoundingMode.UNNECESSARY);
if (scaled.precision() > 38) {
    throw new IllegalArgumentException("Decimal exceeds precision 38");
}
return scaled.toPlainString();
```

Use the string overload of `toDecimal128('...',18)` for each decimal in the SQL INSERT and `fromUnixTimestamp64Milli(...,'UTC')` for the time bounds, as in the earlier sink. Avoid converting BigDecimal to double. See [ClickHouse decimal conversion reference](https://clickhouse.com/docs/sql-reference/functions/type-conversion-functions#todecimal128).

![Precision boundary through decimal strings, BigDecimal and ClickHouse Decimal.]({{ '/assets/images/day-07/decimal-pipeline.svg' | relative_url }})

## 5. Assemble and test the new job

Use `kafka:29092`, `market.raw.trades`, distinct group ID `marketpulse-market-activity`, latest offsets, no watermarks and parallelism 1. Keep Day 06 job as reference; do not deploy two jobs unnecessarily. Core transformation:

```java
DataStream<MarketActivity> activity = messages
    .flatMap(new TradeEventFlatMap())
    .name("Parse and Filter Trades")
    .keyBy(trade -> trade.productId)
    .window(TumblingProcessingTimeWindows.of(Duration.ofSeconds(10)))
    .aggregate(new MarketActivityAggregate(),
               new MarketActivityWindowFunction())
    .name("10-Second Market Activity");

activity.print("ACTIVITY");
activity.sinkTo(new ClickHouseMarketActivitySink())
        .name("ClickHouse Market Activity Sink");
env.execute("MarketPulse Market Activity");
```

Use your existing source variable/imports; the snippet shows the relevant transformation. In `stream-processing/`:

```bash
mvn clean compile test
mvn package -DskipTests
jar tf target/marketpulse-stream-processing-0.1.0-SNAPSHOT.jar \
  | grep -E 'com/marketpulse/.*MarketActivity.*class'
```

38 tests passed: 8 parser, 6 trade count aggregate, 10 trade count writer, 7 market activity aggregate, 7 market activity writer. The new tests cover incremental and merged financial aggregates, empty/invalid inputs, tiny decimals, SQL serialization, precision/scale bounds, and valid zero range.

## 6. Submit and inspect

From `stream-processing/`:

```bash
docker cp target/marketpulse-stream-processing-0.1.0-SNAPSHOT.jar \
  marketpulse-flink-jobmanager:/tmp/marketpulse-day07.jar
docker exec marketpulse-flink-jobmanager /opt/flink/bin/flink run -d \
  -c com.marketpulse.jobs.MarketActivityJob /tmp/marketpulse-day07.jar
curl -fsS http://127.0.0.1:8081/jobs/overview | jq .
JOB_ID=$(curl -fsS http://127.0.0.1:8081/jobs/overview \
  | jq -r '.jobs[] | select(.name == "MarketPulse Market Activity" and .state == "RUNNING") | .jid')
echo "$JOB_ID"
curl -fsS "http://127.0.0.1:8081/jobs/$JOB_ID/plan" | jq .
```

Confirm exactly one intended running job before capture, and the plan includes both print and ClickHouse output. The observed plan had two chained vertices, parallelism 1, with a HASH exchange.

## 7. Capture and reconcile

From repository root:

```bash
python -m ingestion.connectors.coinbase --duration_seconds 30 --kafka
sleep 15
docker logs marketpulse-flink-taskmanager 2>&1 | grep 'ACTIVITY>' | tail -n 10
```

The source summary reported 1,443 messages delivered, including 411 live matches. Wait until the last processing-time window closes and the sink has written it. In ClickHouse:

```sql
SELECT count() AS analytical_rows, sum(trade_count) AS total_trades,
       uniqExact(product_id) AS distinct_products,
       uniqExact(window_start) AS distinct_windows,
       minOrNull(window_start) AS earliest_window,
       maxOrNull(window_end) AS latest_window
FROM market_activity;
```

Expected for the isolated recorded run only: 45, 411, 18, 4, 2026-12-24 06:25:40.000 to 06:26:20.000 UTC. Run the independent Python validator against the exact captured file:

```bash
python -m ingestion.validation.reconcile_market_activity \
  data/raw/coinbase/events_20261224_062544_465978.jsonl
```

It reads match events from the local JSONL, independently accumulates count, size, price × size and extrema by product using Decimal with ample working precision, and derives session range and VWAP (18 decimal places, HALF_UP). It does not depend on Flink outputs. Compare these values with:

```sql
SELECT product_id, sum(trade_count) AS trade_count,
       toString(sum(base_volume)) AS base_volume,
       toString(sum(quote_volume)) AS quote_volume,
       toString(min(min_price)) AS min_price,
       toString(max(max_price)) AS max_price
FROM market_activity
GROUP BY product_id ORDER BY product_id
FORMAT TSV;
```

The transcript showed all 90 core product-level numeric comparisons matching (18 × 5, ignoring insignificant trailing zeros). Total USD notional: 58381.05002653578689. See the [findings report]({{ '/benchmarks/day-07-market-activity-analytics/' | relative_url }}) for the full evidence and analytical queries, including weighted rollups, range normalization and VWAP position.

## 8. Acceptance checks

```sql
SELECT
    countIf(trade_count = 0) AS invalid_counts,
    countIf(base_volume <= 0) AS invalid_base_volume,
    countIf(quote_volume <= 0) AS invalid_quote_volume,
    countIf(min_price <= 0) AS invalid_min_price,
    countIf(max_price < min_price) AS invalid_price_bounds,
    countIf(price_range != max_price - min_price) AS invalid_price_range,
    countIf(vwap < min_price OR vwap > max_price) AS invalid_vwap,
    countIf(dateDiff('millisecond', window_start, window_end) != 10000)
        AS invalid_window_duration
FROM market_activity;

SELECT product_id, window_start, count() AS records
FROM market_activity
GROUP BY product_id, window_start
HAVING records > 1;
```

All eight invalid counters were zero; duplicate query returned zero rows. The final job overview showed RUNNING, two running tasks and zero failed tasks. No new load experiment is necessary. Successful isolated reconciliation does not guarantee exactly-once semantics under restart or reproduce each processing-time window's membership independently.
