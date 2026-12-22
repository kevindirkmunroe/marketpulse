---
layout: page
title: "Day 06 — ClickHouse & Flink Analytical Storage"
permalink: /recipes/day-06-analytical-storage/
---

## Goal and prerequisites

Build the smallest working path from existing Flink trade-count windows to SQL-queryable persistent data. Start with the Day 05 working `TradeCountJob`, the Day 04 Python connectors, and the Day 03 Kafka topics. Run shell commands from the repository root unless explicitly noted. The commands below reconstruct the successful procedure, not a new unattended script. Do not run destructive fixture cleanup against live data.

## 1. Verify the environment

```bash
docker ps
docker stats --no-stream
docker info --format 'CPUs={{.NCPU}} Memory={{.MemTotal}}'
docker exec marketpulse-kafka df -h /var/lib/kafka/data
curl -sS http://127.0.0.1:8081/overview | jq .
```

Observed: Kafka and two Flink containers running, 37 G available in Docker disk, two Flink slots. The old job was not running. Previous logs showed recurring TaskManager/ResourceManager heartbeat timeouts, consistent with the laptop sleep issue investigated on Day 05; the particular latest job failure was not independently diagnosed. For this local validation, ensure the laptop stays awake and submit the new job after configuration. Avoid changing recovery tuning solely to get through this exercise.

```bash
docker pull clickhouse/clickhouse-server:25.8
docker image inspect clickhouse/clickhouse-server:25.8 \
  --format 'OS={{.Os}} Architecture={{.Architecture}}'
```

Observed Linux amd64, image 803 MB (tag 25.8; runtime version 25.8.33.6). The tag is a release series, not an immutable digest.

## 2. Deploy ClickHouse

Reference configuration for `infrastructure/clickhouse/docker-compose.yml` (reconstructed, not a verbatim copy of the local file):

```yaml
name: marketpulse-clickhouse

services:
  clickhouse:
    image: clickhouse/clickhouse-server:25.8
    container_name: marketpulse-clickhouse
    hostname: clickhouse
    ports:
      - "127.0.0.1:8123:8123"
      - "127.0.0.1:9000:9000"
    environment:
      CLICKHOUSE_DB: marketpulse
      CLICKHOUSE_USER: marketpulse
      CLICKHOUSE_PASSWORD: ${CLICKHOUSE_PASSWORD:?Set CLICKHOUSE_PASSWORD}
      CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT: "1"
    mem_limit: 1536m
    volumes:
      - clickhouse-data:/var/lib/clickhouse
    networks:
      - marketpulse-network

volumes:
  clickhouse-data:

networks:
  marketpulse-network:
    external: true
```

Keep the existing Compose configuration if it matches the verified runtime. If creating a local `.env`, set a private value for `CLICKHOUSE_PASSWORD`; keep `.env` out of Git and use only a placeholder in `.env.example`. Do not paste the value into the journal or logs. Existing database authentication may need an explicit credential change when rotating a password; editing Compose alone is not a universal rotation mechanism.

```bash
docker compose --env-file .env \
  -f infrastructure/clickhouse/docker-compose.yml config --quiet
docker compose --env-file .env \
  -f infrastructure/clickhouse/docker-compose.yml up -d
docker ps
docker stats --no-stream marketpulse-clickhouse
curl -sS --fail http://127.0.0.1:8123/ping
```

Expected: healthy service, HTTP port 8123 and native port 9000 on host loopback. The startup observation was 202.3 MiB of a 1.5 GiB memory limit.

Authenticate independently (enter the actual secret at the prompt):

```bash
docker exec -it marketpulse-clickhouse \
  clickhouse-client --user marketpulse --password --database marketpulse
```

```sql
SELECT version();
SHOW DATABASES;
SELECT currentDatabase(), currentUser();
```

The first authentication attempt failed; a subsequent attempt succeeded. ClickHouse uses SQL `SHOW DATABASES;`, not PostgreSQL-style meta-commands. The delay-accounting warning concerned OS metrics and did not prevent the SQL tests.

Host HTTP and internal DNS checks:

```bash
curl -sS --fail --user marketpulse \
  http://127.0.0.1:8123/ \
  --data-binary 'SELECT version(), currentUser()'
docker exec marketpulse-flink-taskmanager getent hosts clickhouse
docker exec marketpulse-flink-taskmanager curl -sS --fail http://clickhouse:8123/ping
```

The TaskManager resolved the shared-network service name, and ping returned `Ok.` It must use the **container network** address, not the host loopback interface.

## 3. Create the analytical schema

DDL (candidate location `analytics/clickhouse/001_create_trade_counts.sql`):

```sql
CREATE DATABASE IF NOT EXISTS marketpulse;

CREATE TABLE IF NOT EXISTS marketpulse.trade_counts
(
    product_id LowCardinality(String),
    window_start DateTime64(3, 'UTC'),
    window_end DateTime64(3, 'UTC'),
    trade_count UInt64
)
ENGINE = MergeTree
ORDER BY (product_id, window_start);
```

Execute in the authenticated client. Then verify:

```sql
SHOW TABLES;
DESCRIBE TABLE marketpulse.trade_counts;
SHOW CREATE TABLE marketpulse.trade_counts;

SELECT database, name, engine, sorting_key, primary_key, total_rows, total_bytes
FROM system.tables
WHERE database = 'marketpulse' AND name = 'trade_counts';
```

Expected for a new table: MergeTree; sorting and primary keys `product_id, window_start`; zero rows and bytes. The logical sorting key is not a unique constraint. No custom partitioning, TTL or replication was established.

## 4. Verify SQL with a fixture

Use an empty **development** table. The following fixture reproduces the observed product and time totals:

```sql
INSERT INTO marketpulse.trade_counts VALUES
  ('BTC-USD', '2026-12-21 12:00:00.000', '2026-12-21 12:00:10.000', 42),
  ('BTC-USD', '2026-12-21 12:00:10.000', '2026-12-21 12:00:20.000', 55),
  ('BTC-USD', '2026-12-21 12:00:20.000', '2026-12-21 12:00:30.000', 61),
  ('ETH-USD', '2026-12-21 12:00:00.000', '2026-12-21 12:00:10.000', 18),
  ('ETH-USD', '2026-12-21 12:00:10.000', '2026-12-21 12:00:20.000', 22),
  ('ETH-USD', '2026-12-21 12:00:20.000', '2026-12-21 12:00:30.000', 30),
  ('SOL-USD', '2026-12-21 12:00:00.000', '2026-12-21 12:00:10.000', 10),
  ('SOL-USD', '2026-12-21 12:00:10.000', '2026-12-21 12:00:20.000', 13),
  ('SOL-USD', '2026-12-21 12:00:20.000', '2026-12-21 12:00:30.000', 19);
```

```sql
SELECT count(), uniqExact(product_id), sum(trade_count)
FROM marketpulse.trade_counts;

SELECT product_id, count() AS total_windows,
       sum(trade_count) AS total_trades,
       round(avg(trade_count), 2) AS avg_trades_per_window
FROM marketpulse.trade_counts
GROUP BY product_id ORDER BY total_trades DESC;

SELECT window_start, sum(trade_count) AS total_trades
FROM marketpulse.trade_counts
GROUP BY window_start ORDER BY window_start;

SELECT name, active, rows, bytes_on_disk, data_compressed_bytes,
       data_uncompressed_bytes, marks
FROM system.parts
WHERE database = 'marketpulse' AND table = 'trade_counts' AND active = 1;

SELECT product_id, window_start,
       toUnixTimestamp64Milli(window_start) AS epoch_ms,
       fromUnixTimestamp64Milli(toUnixTimestamp64Milli(window_start), 'UTC')
           AS reconstructed_timestamp
FROM marketpulse.trade_counts
ORDER BY product_id, window_start LIMIT 3;
```

Expected fixture totals: nine rows, three products, 270 trades. Window totals 70, 90, 110; BTC 158, ETH 70, SOL 42. The timestamp conversion round-tripped the three displayed values. Part sizes were measured, not asserted as fixed.

## 5. Configure the Flink writer environment

Add the following keys under the **TaskManager service's existing environment mapping**, alongside (not inside) the multiline `FLINK_PROPERTIES` value. Preserve the existing Flink settings; the following illustrates the required indentation:

```yaml
environment:
  FLINK_PROPERTIES: |
    jobmanager.rpc.address: flink-jobmanager
    taskmanager.memory.process.size: 1536m
    taskmanager.numberOfTaskSlots: 2
    parallelism.default: 1
  CLICKHOUSE_URL: http://clickhouse:8123/
  CLICKHOUSE_USER: marketpulse
  CLICKHOUSE_PASSWORD: ${CLICKHOUSE_PASSWORD:?Set CLICKHOUSE_PASSWORD}
```

The first environment check returned empty URL and user, demonstrating that the variables had not reached the container. After correcting indentation, the environment was verified. Recreating the Flink cluster removes running session jobs and resets its in-memory job history; do this only when ready to resubmit and after handling any running jobs appropriately.

```bash
docker compose --env-file .env \
  -f infrastructure/flink/docker-compose.yml config --quiet
docker compose --env-file .env \
  -f infrastructure/flink/docker-compose.yml down
docker compose --env-file .env \
  -f infrastructure/flink/docker-compose.yml up -d
docker exec marketpulse-flink-taskmanager \
  sh -c 'echo "URL=$CLICKHOUSE_URL"; echo "USER=$CLICKHOUSE_USER"; test -n "$CLICKHOUSE_PASSWORD" && echo "Password configured"'
```

Expected:

```text
URL=http://clickhouse:8123/
USER=marketpulse
Password configured
```

Test the credentials and schema from the actual execution environment:

```bash
docker exec marketpulse-flink-taskmanager \
  sh -c 'curl -sS --fail \
    --user "$CLICKHOUSE_USER:$CLICKHOUSE_PASSWORD" \
    "$CLICKHOUSE_URL" \
    --data-binary "SELECT count(), sum(trade_count) FROM marketpulse.trade_counts"'
curl -sS http://127.0.0.1:8081/overview | jq .
```

Observed fixture values: 9 rows, 270 trades; one TaskManager, two free slots, zero jobs running. Never print the password itself.

## 6. Implement the direct analytical sink

Source files under `stream-processing/src/main/java/com/marketpulse/`:

| File | Responsibility |
|---|---|
| sinks/ClickHouseTradeCountSink.java | Flink Sink V2 factory for the execution-side writer. |
| sinks/ClickHouseTradeCountWriter.java | Validates rows, constructs INSERT SQL, uses Java 17 HTTP client with runtime credentials, checks response. |
| jobs/TradeCountJob.java | Existing Kafka source, parse/filter, keyed aggregate and console sink; attaches the ClickHouse sink. |

The writer's baseline contract: validate the record, product and count; ensure the window end is after its start; convert epoch milliseconds with `fromUnixTimestamp64Milli(..., 'UTC')`; submit one HTTP POST INSERT per aggregate; fail visibly on unsuccessful response. Use the environment variables inside the TaskManager rather than embedding credentials in Java. A representative shape of the SQL is:

```sql
INSERT INTO marketpulse.trade_counts
    (product_id, window_start, window_end, trade_count)
SELECT 'BTC-USD',
       fromUnixTimestamp64Milli(1797854400000, 'UTC'),
       fromUnixTimestamp64Milli(1797854410000, 'UTC'),
       42;
```

For this baseline, allow only validated product strings such as `BTC-USD` and numeric timestamps/counts. Keep timeout handling explicit. No application-level retry or checkpoint-coupled commit is implemented. The writer does not batch rows; a successful HTTP response is not a complete end-to-end exactly-once contract.

The relevant addition to the existing job is:

```java
tradeCounts.print("COUNT");
tradeCounts.sinkTo(new ClickHouseTradeCountSink())
           .name("ClickHouse Trade Count Sink");
```

Keep the processing-time window, product keying, parse/filter and parallelism unchanged. No new Maven connector dependency was needed for the direct HTTP writer.

Preserve the test suite:

| Unit suite | Tests |
|---|---:|
| TradeEventParserTest | 8 |
| TradeCountAggregateTest | 6 |
| ClickHouseTradeCountWriterTest | 10 |
| **Total** | **24** |

The successful final build reported zero failures, errors or skips. The writer tests cover its baseline validation and SQL representation (including valid/invalid values and millisecond timestamps). Unit tests do not replace the actual database integration test.

From the repository root:

```bash
(cd stream-processing && mvn clean package)
jar tf stream-processing/target/marketpulse-stream-processing-0.1.0-SNAPSHOT.jar \
  | grep 'com/marketpulse/sinks/'
javap -c -classpath stream-processing/target/marketpulse-stream-processing-0.1.0-SNAPSHOT.jar \
  com.marketpulse.jobs.TradeCountJob \
  | grep -E 'ClickHouseTradeCountSink|sinkTo'
```

Both sink classes and the `sinkTo` call were present in the built JAR. Maven Shade emitted overlapping metadata/module warnings; the build succeeded. The Flink CLI's `jdk.compiler` module warnings were nonblocking in this run.

## 7. Deploy and confirm the execution plan

**Only after verifying the table contains fixture rows and no real data**, use the authenticated SQL client to remove the fixture. Do not repeat this against the completed live dataset:

```sql
TRUNCATE TABLE marketpulse.trade_counts;
SELECT count(), sum(trade_count) FROM marketpulse.trade_counts;
```

Expected zero for both. Use `minOrNull` and `maxOrNull` in empty-table checks rather than reading default epoch values as actual observed windows.

Deploy a uniquely named copy of the freshly built artifact to avoid the stale-JAR issue encountered on Day 05. Confirm no older job is running; cancel only an explicitly identified obsolete test job if necessary.

```bash
docker cp stream-processing/target/marketpulse-stream-processing-0.1.0-SNAPSHOT.jar \
  marketpulse-flink-jobmanager:/tmp/marketpulse-day06-step07.jar
docker exec marketpulse-flink-jobmanager \
  /opt/flink/bin/flink run -d \
  -c com.marketpulse.jobs.TradeCountJob \
  /tmp/marketpulse-day06-step07.jar
curl -sS http://127.0.0.1:8081/jobs/overview | jq .
```

Use the new job ID from the submission output (observed: `c28b735f76e7f26bfb27b295ea0d2485`; a repeat run receives a different ID):

```bash
JOB_ID="$(curl -sS http://127.0.0.1:8081/jobs/overview \
  | jq -r '.jobs[] | select(.state=="RUNNING" and .name=="MarketPulse Trade Count") | .jid')"
printf '%s\n' "$JOB_ID"
curl -sS "http://127.0.0.1:8081/jobs/$JOB_ID/plan" | jq '.plan.nodes'
```

Expect exactly one matching running job; if there is more than one ID, resolve the duplicate before using the query result. The plan should show two chains, including `Window(TumblingProcessingTimeWindows(10000), ...)` with `Sink: Print to Std. Out` **and** `ClickHouse Trade Count Sink: Writer`, plus the Kafka source and parser. This is stronger deployment verification than a successful compile.

![Deployed execution graph.]({{ '/assets/images/day-06/flink-execution-graph.svg' | relative_url }})

## 8. Run a single live validation

Ensure no other connector or producer is publishing to the trade topic. Run the producer from the repository root and then allow the last aligned window to close:

```bash
python -m ingestion.connectors.coinbase --duration_seconds 30 --kafka
sleep 15
LATEST_SUMMARY=$(ls -t data/raw/coinbase/*.summary.json | head -n 1)
jq '{match: .event_types.match, total_messages, kafka: {enqueued: .kafka.enqueued, delivered: .kafka.delivered, failed: .kafka.failed, rejected: .kafka.rejected, pending: .kafka.pending}}' "$LATEST_SUMMARY"
```

Observed summary from `events_20261222_062657_552565.summary.json`: 338 matches, 1,297 total messages, all 1,297 delivered.

Restrict log reconciliation to the isolated run. In the fresh TaskManager of the actual test, the existing COUNT lines represented that run:

```bash
docker logs marketpulse-flink-taskmanager 2>&1 \
  | grep 'COUNT>' \
  | sed -E 's/.*count=([0-9]+).*/\1/' \
  | awk '{sum += $1; rows++} END {
      print "Analytical rows:", rows+0;
      print "Total trades:", sum+0
    }'
```

For repeated runs, use an explicit UTC run boundary with `docker logs --since` or filter on the known window range; do not sum stale output.

Then query the ClickHouse client:

```sql
SELECT count() AS analytical_rows,
       uniqExact(product_id) AS distinct_products,
       uniqExact(window_start) AS distinct_windows,
       sum(trade_count) AS total_trades,
       minOrNull(window_start) AS earliest_window,
       maxOrNull(window_end) AS latest_window_end
FROM trade_counts;

SELECT product_id, count() AS total_windows,
       sum(trade_count) AS total_trades,
       round(avg(trade_count), 2) AS avg_trades_per_window
FROM trade_counts GROUP BY product_id ORDER BY total_trades DESC;

SELECT window_start, count() AS active_products,
       sum(trade_count) AS total_trades
FROM trade_counts GROUP BY window_start ORDER BY window_start;

SELECT product_id, window_start, count() AS occurrences
FROM trade_counts GROUP BY product_id, window_start HAVING count() > 1;
```

For the observed isolated run, Flink and ClickHouse both produced 38 rows and summed to 338 trades; 16 distinct products, four window starts, no duplicate key groups. Future live counts will differ; the reconciliation invariant, not those exact numbers, is the acceptance criterion.

## 9. Validate persistence

With ingestion stopped and all expected output present in the database, record the following query result:

```sql
SELECT count() AS analytical_rows,
       sum(trade_count) AS total_trades,
       uniqExact(product_id) AS distinct_products,
       uniqExact(window_start) AS distinct_windows,
       groupBitXor(cityHash64(product_id, window_start, window_end, trade_count))
           AS dataset_checksum
FROM trade_counts;
```

In the shell:

```bash
docker inspect marketpulse-clickhouse --format '{{json .Mounts}}' | jq .
docker restart marketpulse-clickhouse
curl -sS --fail http://127.0.0.1:8123/ping
```

Wait for readiness if needed. Reconnect via the authenticated client and repeat the checksum query. Verify Flink:

```bash
curl -sS http://127.0.0.1:8081/overview | jq .
```

Observed before and after: 38 rows, 338 trades, 16 products, four windows, checksum `10251626729729830885`. Named volume `marketpulse-clickhouse_clickhouse-data` was mounted at `/var/lib/clickhouse`. Flink remained running with one available slot and zero failed jobs.

Keep the live dataset for subsequent querying. Do not remove the volume or truncate the populated table as part of routine shutdown.

## Completion criteria

- [x] ClickHouse healthy and authenticated from host and TaskManager
- [x] Table schema and fixture queries validated
- [x] Writer attached to the running Flink plan
- [x] All 24 Java unit tests passed
- [x] Live source/Flink/ClickHouse trade totals agree
- [x] No duplicate product/window groups in isolated run
- [x] Stored results retained across controlled idle restart
- [ ] Active-write recovery, deduplication and checkpoint recovery — deferred
- [ ] Batching, retention tuning, load benchmarks and event-time semantics — deferred

[Day 06 journal]({{ '/devlog/2026/12/21/analytical-storage.html' | relative_url }}) · [Engineering findings]({{ '/benchmarks/day-06-analytical-storage/' | relative_url }})
