---
layout: page
title: "Day 08 — Market Activity Visualization"
permalink: /recipes/day-08-market-activity-visualization/
---

## Objective

Connect Grafana to the Day 07 ClickHouse analytical table, verify historical data before ingestion, build one ten-panel dashboard, run the live path for five minutes, reconcile counts and verify persistence across a full stack lifecycle. These are reconstructed reference instructions; they do not replace the repository's existing source or exported dashboard.

## 1. Start and inspect the baseline

From the repository root:

```bash
bash marketpulse_up.sh
docker ps
docker stats --no-stream
docker info --format 'CPUs={{.NCPU}} Memory={{.MemTotal}}'
curl -fsS http://127.0.0.1:8081/overview | jq .
docker network inspect marketpulse-network \
  --format '{{range .Containers}}{{.Name}} {{.IPv4Address}}{{println}}{{end}}'
```

Connect to ClickHouse (enter the database user's password when prompted):

```bash
docker exec -it marketpulse-clickhouse clickhouse-client \
  --user marketpulse --password --database marketpulse
```

```sql
SELECT count() AS analytical_rows,
       sum(trade_count) AS total_trades,
       round(sum(quote_volume), 2) AS usd_notional,
       uniqExact(product_id) AS active_products,
       minOrNull(window_start) AS first_window,
       maxOrNull(window_end) AS last_window
FROM market_activity;
```

Day 07's known data: 45 rows, 411 trades, $58,381.05, 18 products, from 2026-12-24 06:25:40 to 06:26:20 UTC (end boundary). Preserve these records.

### Local ClickHouse resource adjustment

The proposed low-memory override targets a 1.5 GiB development container. Use the repository's actual tested `infrastructure/clickhouse/config.d/low_mem.xml`. The following illustrates the cache and background-pool settings discussed on Day 08, with selective telemetry logging disabled; retain `part_log` for diagnostic use. The exact final contents of the local XML were not attached. Keep merge-tree free-entry thresholds compatible with the reduced pool, and verify a successful startup (rather than assuming these illustrative settings are sufficient on every version).

```xml
<clickhouse>
    <mark_cache_size>268435456</mark_cache_size>
    <uncompressed_cache_size>134217728</uncompressed_cache_size>
    <background_pool_size>2</background_pool_size>
    <background_merges_mutations_concurrency_ratio>1</background_merges_mutations_concurrency_ratio>
    <merge_tree>
        <number_of_free_entries_in_pool_to_execute_mutation>1</number_of_free_entries_in_pool_to_execute_mutation>
        <number_of_free_entries_in_pool_to_lower_max_size_of_merge>1</number_of_free_entries_in_pool_to_lower_max_size_of_merge>
        <number_of_free_entries_in_pool_to_execute_optimize_entire_partition>1</number_of_free_entries_in_pool_to_execute_optimize_entire_partition>
    </merge_tree>
    <asynchronous_metric_log remove="1"/>
    <metric_log remove="1"/>
    <trace_log remove="1"/>
</clickhouse>
```

Add the read-only file mount alongside, not in place of, the existing ClickHouse named data volume:

```yaml
volumes:
  # Preserve the existing /var/lib/clickhouse named-volume mount.
  - ./config.d/low_mem.xml:/etc/clickhouse-server/config.d/low_mem.xml:ro
```

Only recreate ClickHouse when no job is actively writing:

```bash
docker compose --env-file .env \
  -f infrastructure/clickhouse/docker-compose.yml up -d --force-recreate
curl -fsS http://127.0.0.1:8123/ping
docker stats --no-stream
```

Observed before and after: 698.5 MiB → 493.1 MiB. CPU 47.46% → 47.41%. Verify table contents again. This is a local adjustment, not a production tuning recommendation.

## 2. Start Grafana

Actual path: `infrastructure/monitoring/grafana/docker-compose.yml`.

```yaml
name: marketpulse-grafana
services:
  grafana:
    image: grafana/grafana:12.3.0
    container_name: marketpulse-grafana
    hostname: grafana
    ports:
      - "127.0.0.1:3000:3000"
    environment:
      GF_SECURITY_ADMIN_USER: admin
      GF_SECURITY_ADMIN_PASSWORD: ${GRAFANA_ADMIN_PASSWORD:?Set GRAFANA_ADMIN_PASSWORD}
      GF_USERS_ALLOW_SIGN_UP: "false"
      GF_PLUGINS_PREINSTALL: grafana-clickhouse-datasource@4.26.0
    volumes:
      - grafana-data:/var/lib/grafana
    networks:
      - marketpulse-network
    mem_limit: 768m
    cpus: 1.0
volumes:
  grafana-data:
networks:
  marketpulse-network:
    external: true
```

Use a unique admin password in the ignored root `.env`. Do not commit or print secrets. The initial admin password environment variable configures a fresh Grafana database; for a persisted account, use Grafana's password-management workflow.

```bash
docker compose --env-file .env \
  -f infrastructure/monitoring/grafana/docker-compose.yml up -d
curl -fsS http://127.0.0.1:3000/api/health | jq .
docker exec marketpulse-grafana grafana cli plugins ls
```

Expected: database `ok`, Grafana 12.3.0, ClickHouse plugin 4.26.0. Visit http://127.0.0.1:3000/.

## 3. Connect the data source

Use the existing authorized ClickHouse account to create a separate query-only principal (replace the placeholder locally; do not paste passwords into the journal):

```sql
CREATE USER IF NOT EXISTS grafana_reader
IDENTIFIED WITH sha256_password BY 'REPLACE_WITH_UNIQUE_LOCAL_PASSWORD';
GRANT SELECT ON marketpulse.* TO grafana_reader;
SHOW GRANTS FOR grafana_reader;
```

If the user exists, rotate its credential via `ALTER USER` as appropriate. Verify grants; this recipe shows the intended access scope, not a recorded permission-denial test.

In Grafana, sign in as the Grafana administrator and add a ClickHouse data source:

| Field | Value |
|---|---|
| Name | MarketPulse ClickHouse |
| Server address | clickhouse |
| Server port | 8123 |
| Protocol | HTTP |
| TLS | Off for private local Docker network only |
| Username | grafana_reader |
| Password | Dedicated database reader credential |
| Default database | marketpulse |

Save & test. An unexpected packet [72] handshake error on 8123 was resolved by changing Native to HTTP. Inside a container, `localhost` refers to that container, not the ClickHouse server.

Start in Explore (table format):

```sql
SELECT count() AS analytical_rows,
       sum(trade_count) AS total_trades,
       round(sum(quote_volume), 2) AS usd_notional,
       uniqExact(product_id) AS active_products
FROM marketpulse.market_activity;
```

The initial CSV export was 45, 411, 58381, 18; the displayed notional is rounded. Grafana does not replace the exact stored decimals. Use panel inspection to export CSV, and save screenshots for visual evidence.

## 4. Verify the time range and query contract

Create a dashboard named Market Activity (or retain the existing saved name). Set the absolute historical range in the browser's Pacific timezone: December 23, 22:25:30 to 22:26:30 (equivalent to December 24, 06:25:30 to 06:26:30 UTC). The Day 08 sessions used browser-local displays; if explicitly using UTC in the picker, verify with epochs instead of assuming input interpretation.

In the SQL editor, table format:

```sql
SELECT sum(trade_count) AS trades
FROM marketpulse.market_activity
WHERE $__timeFilter(window_start);
```

Equivalent explicit macro bounds for diagnosis:

```sql
SELECT sum(trade_count) AS trades
FROM marketpulse.market_activity
WHERE window_start >= $__fromTime
  AND window_start <= $__toTime;
```

Expected both return 411 before new capture. If mismatched, inspect numeric time boundaries, not formatted strings. For example:

```sql
SELECT min(toUnixTimestamp64Milli(window_start)) AS data_start,
       max(toUnixTimestamp64Milli(window_start)) AS data_end,
       toUnixTimestamp64Milli(toDateTime64($__fromTime, 3, 'UTC')) AS range_start,
       toUnixTimestamp64Milli(toDateTime64($__toTime, 3, 'UTC')) AS range_end
FROM marketpulse.market_activity;
```

The [formatted export]({{ '/assets/data/day-08/timezone-formatted-export.csv' | relative_url }}) displayed 06:25–06:27 UTC, whereas the [numeric export]({{ '/assets/data/day-08/timezone-epoch-export.csv' | relative_url }}) showed bounds 1798122300–1798122420 in epoch seconds (14:25–14:27 UTC). Data starts were 1798093540–1798093570 (06:25:40–06:26:10 UTC). This is an eight-hour discrepancy. Correct the picker input or dashboard timezone and verify the expanded query in the inspector.

![Trade count in Grafana Explore, showing the four historical window values.]({{ '/assets/images/day-08/explore-trade-series.webp' | relative_url }})

## 5. Add the dashboard panels

Use the MarketPulse ClickHouse datasource, SQL editor, and time filter for each. SQL below is a reproducible reconstruction of the ten measures; it is not an export of Grafana's exact saved JSON. For time-series queries select time-series format and return a timestamp column named `time`. For stat, donut and gauge views, table format is sufficient. Use Grafana's units and decimals to format values, leaving precision intact in the database.

### Panel 1 — Total Trades (Stat)

```sql
SELECT sum(trade_count) AS total_trades
FROM marketpulse.market_activity
WHERE $__timeFilter(window_start);
```

### Panel 2 — Traded Notional (Stat, USD)

```sql
SELECT round(sum(quote_volume), 2) AS usd_notional
FROM marketpulse.market_activity
WHERE $__timeFilter(window_start);
```

### Panel 3 — Active Products (Stat)

```sql
SELECT uniqExact(product_id) AS active_products
FROM marketpulse.market_activity
WHERE $__timeFilter(window_start);
```

### Panel 4 — Average Trade Value (Stat, USD)

```sql
SELECT if(
    sum(trade_count) = 0,
    NULL,
    round(divideDecimal(
        sum(quote_volume),
        toDecimal128(greatest(sum(trade_count), 1), 0),
        18
    ), 2)
) AS average_trade_value
FROM marketpulse.market_activity
WHERE $__timeFilter(window_start);
```

Two observed failures: code 43 when the denominator was UInt64; code 153 when a nullable zero denominator was used. The guarded denominator is always at least one, even if the expression is evaluated for an empty range. The conditional returns NULL when no trades exist. Nonempty historical result: $142.05. Set “No value” to N/A; disable unintended threshold coloring (red does not automatically mean a risk violation). Test an empty range explicitly before production use.

### Panel 5 — Trade Activity Over Time (Time series, bars)

```sql
SELECT window_start AS time, sum(trade_count) AS trades
FROM marketpulse.market_activity
WHERE $__timeFilter(window_start)
GROUP BY time ORDER BY time;
```

### Panel 6 — Trade Notional Over Time (Time series, bars, USD)

```sql
SELECT window_start AS time, round(sum(quote_volume), 2) AS traded_notional
FROM marketpulse.market_activity
WHERE $__timeFilter(window_start)
GROUP BY time ORDER BY time;
```

Do not treat missing rows as measured zero trades unless you also know ingestion was functioning. A window exists only for products with eligible events.

### Panel 7 — Market Notional Concentration (Donut, USD)

```sql
SELECT product_id, round(sum(quote_volume), 2) AS notional
FROM marketpulse.market_activity
WHERE $__timeFilter(window_start)
GROUP BY product_id ORDER BY notional DESC;
```

Use all rows; legend table shows value and percentage. Rounding for display can slightly affect computed shares.

### Panel 8 — Normalized Price Range (Horizontal bar chart, custom unit `suffix: bps`)

```sql
SELECT product_id,
       round(10000.0 * toFloat64(max(max_price) - min(min_price))
             / nullIf(toFloat64(min(min_price)), 0), 2) AS range_bps
FROM marketpulse.market_activity
WHERE $__timeFilter(window_start)
GROUP BY product_id ORDER BY range_bps DESC;
```

The selected-interval proportional high–low range is not a return, directional signal or volatility estimator. Use a custom bps suffix rather than the bits-per-second unit.

### Panel 9 — Selected Product VWAP Over Time (Time series, line with points)

In Dashboard Settings → Variables, add a query variable with name `product`, label Product, same ClickHouse datasource, refresh on dashboard load, single selection, no “All”:

```sql
SELECT DISTINCT product_id
FROM marketpulse.market_activity
ORDER BY product_id;
```

Panel title: `${product} — VWAP Over Time`.

```sql
SELECT window_start AS time, toFloat64(vwap) AS vwap
FROM marketpulse.market_activity
WHERE $__timeFilter(window_start)
  AND product_id = ${product:sqlstring}
ORDER BY time;
```

The product selector only belongs on this series. Retain the other nine panels as market-wide views. Do not connect missing windows by default; pick enough axis decimals for low-priced assets (e.g. ADA requires more than ordinary two-decimal USD display). The lifecycle screenshot shows the ADA selection, but a controlled before/after variable-switch regression was not recorded.

### Panel 10 — VWAP Position Within Price Range (Bar gauge, Percent 0–100)

```sql
SELECT product_id,
       round(100.0 * (
           toFloat64(sum(quote_volume))
             / nullIf(toFloat64(sum(base_volume)), 0)
           - toFloat64(min(min_price))
       ) / nullIf(toFloat64(max(max_price) - min(min_price)), 0), 2)
         AS vwap_position_pct
FROM marketpulse.market_activity
WHERE $__timeFilter(window_start)
GROUP BY product_id
HAVING max(max_price) > min(min_price)
ORDER BY vwap_position_pct DESC;
```

Use all values, labels from product_id, no directional threshold interpretation. Session VWAP is total quote volume / total base volume, not the mean of window VWAPs. Exclude flat-price intervals because the position is undefined. Float64 is used only for chart presentation of derived ratios or series, not the stored financial computation.

### Historical acceptance check

KPI values: 411, $58.38K, 18 and $142.05. Verify the [four window results]({{ '/assets/data/day-08/historical-windows.csv' | relative_url }}) and [product metrics]({{ '/assets/data/day-08/historical-product-metrics.csv' | relative_url }}). The historical range results include ADA 7.75 bps, SUI 6.97 bps, XRP 6.35 bps. The notional shares include BTC 56.96% and ETH 13.77%.

## 6. Run the live pipeline

Ensure only the intended Market Activity job is running. After a fresh infrastructure startup, build the existing artifact and submit it (save IDE changes first):

```bash
(cd stream-processing && mvn clean package)
docker cp stream-processing/target/marketpulse-stream-processing-0.1.0-SNAPSHOT.jar \
  marketpulse-flink-jobmanager:/tmp/marketpulse-day08.jar
docker exec marketpulse-flink-jobmanager /opt/flink/bin/flink run -d \
  -c com.marketpulse.jobs.MarketActivityJob /tmp/marketpulse-day08.jar
curl -fsS http://127.0.0.1:8081/jobs/overview | jq .
```

Wait until RUNNING and the source is ready to consume fresh messages. Set the dashboard to Last 5 minutes, with a short refresh interval (e.g. 5 seconds); then:

```bash
python -m ingestion.connectors.coinbase --duration_seconds 300 --kafka
# Let the final 10-second window close and its synchronous writes finish.
sleep 15
LATEST_SUMMARY=$(ls -t data/raw/coinbase/*.summary.json | head -n 1)
jq '{duration_seconds,total_messages,event_types,kafka}' "$LATEST_SUMMARY"
docker stats --no-stream
curl -fsS http://127.0.0.1:8081/jobs/overview | jq .
```

For the completed Day 08 capture specifically, isolate the historical session instead of using the moving dashboard interval:

```sql
SELECT count() AS analytical_rows,
       sum(trade_count) AS total_trades,
       round(sum(quote_volume), 2) AS notional,
       uniqExact(product_id) AS active_products,
       uniqExact(window_start) AS distinct_windows,
       min(window_start) AS first_window,
       max(window_end) AS last_window
FROM marketpulse.market_activity
WHERE window_start >= toDateTime64('2026-12-26 21:26:00', 3, 'UTC')
  AND window_start < toDateTime64('2026-12-26 21:31:30', 3, 'UTC');
```

The observed query used the lower bound only; the upper bound above isolates the recorded capture on future populated tables. New session: 387 rows / 6,787 live matches / $2,387,021.10 / 20 products / 31 windows. Cumulative 432 rows / 7,198 trades. Confirm no duplicate keys:

```sql
SELECT product_id, window_start, count() AS records
FROM marketpulse.market_activity
GROUP BY product_id, window_start
HAVING records > 1;
```

Expected no rows. The source captured 6,787 `match` messages; all 19,591 envelopes were delivered to Kafka. Do not compare the market topic count (13,614) to the analytical trade count, because the topic includes ticker and last_match records too.

## 7. Save and export the dashboard

Save in Grafana; export the dashboard JSON using the dashboard export facility. Keep the original export at:

```text
infrastructure/monitoring/grafana/dashboards/market-activity.json
```

Inspect it for unintended secrets and datasource references before committing it. A UI-created dashboard is persisted in Grafana's named volume; the export is not mounted or read automatically. Use it for manual import or configure file provisioning later. Preserve the original exported JSON rather than synthesizing a new dashboard from the recipe. The export was not provided with the documentation inputs.

## 8. Update lifecycle scripts and validate recreation

Both root scripts should now declare:

```bash
GRAFANA_COMPOSE="infrastructure/monitoring/grafana/docker-compose.yml"
```

Include that variable in the file-existence preflight and quiet validation:

```bash
docker compose --env-file .env -f "$GRAFANA_COMPOSE" config --quiet
```

In `marketpulse_up.sh`, after Kafka, ClickHouse and Flink are ready, start Grafana:

```bash
grafana_ready() {
    curl -fsS --max-time 2 http://127.0.0.1:3000/api/health |
        jq -e '.database == "ok"' >/dev/null
}
echo "Starting Grafana..."
docker compose --env-file .env -f "$GRAFANA_COMPOSE" up -d
wait_for "Grafana HTTP endpoint" grafana_ready
```

Add the Grafana dashboard URL to the final printed endpoints. In `marketpulse_down.sh`, insert Grafana before shutting down Flink:

```bash
echo "Shutting down Grafana..."
docker compose --env-file .env -f "$GRAFANA_COMPOSE" down
```

The existing order then continues Flink → ClickHouse → Kafka (Kafka owns the shared network). Never add `-v` to Compose down commands for this test.

Only after stopping Python capture and allowing windows and writes to finish, record the table fingerprint. This reconstructed query includes the ten persisted columns:

```sql
SELECT count() AS analytical_rows,
       sum(trade_count) AS total_trades,
       groupBitXor(cityHash64(
           product_id, window_start, window_end, trade_count,
           base_volume, quote_volume, min_price, max_price, price_range, vwap
       )) AS dataset_checksum
FROM marketpulse.market_activity;
```

Use **the identical query** before and after shutdown. The reported Day 08 fingerprint was 91321326917154459 on both sides; the complete original checksum SQL was not attached. A hash is a useful regression fingerprint but not a cryptographic identity proof.

```bash
bash -n marketpulse_up.sh
bash -n marketpulse_down.sh
bash marketpulse_down.sh
bash marketpulse_up.sh
docker ps
curl -fsS http://127.0.0.1:8081/overview | jq .
docker exec marketpulse-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 --list
```

Repeat the checksum query. Query the database and open the same historical dashboard range. For this session, set an absolute range including 2026-12-26 21:26:20–21:31:30 UTC (13:26:20–13:31:30 Pacific); the restored dashboard shows 6,787 trades, $2.39M, 20 active products and $351.70 average. Change product selector if desired. Expect no running Flink job until manually submitted.

![Live-session dashboard after full container recreation.]({{ '/assets/images/day-08/restart-overview.webp' | relative_url }})

Acceptance criteria: service health, new container IDs, preserved named volumes, matching dataset fingerprint, dashboard and datasource accessible, Kafka topic metadata present, Flink idle but ready. This is a graceful lifecycle test; state restoration, sink retries, checkpointing, Kafka offset replay and exactly-once semantics are deferred.

## Reference

- [Day 08 journal]({{ '/devlog/2026/12/25/market-activity-visualization.html' | relative_url }})
- [Day 08 engineering findings]({{ '/benchmarks/day-08-market-activity-visualization/' | relative_url }})
