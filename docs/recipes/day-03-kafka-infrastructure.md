---
layout: page
title: "Day 03 — Kafka Infrastructure: Step-by-Step Guide"
permalink: /recipes/day-03-kafka-infrastructure/
---

[Day 03 journal]({{ '/devlog/2026/12/13/kafka-infrastructure.html' | relative_url }})

Run from repository root. Commands assume Docker Compose v2, jq, Python environment from earlier days and the captured JSONL files. Test commands are intended for a fresh test topic; rerunning on an existing topic changes offsets.

## 1. Assess resources

```bash
docker info
docker ps
docker system df
df -h /
du -sh data/raw/*
```

Stop unrelated containers only if safe. Do not prune volumes. The observed Docker filesystem had 37.4 GB free; 24-hour retention is a development compromise.

## 2. Pin the Kafka image

```bash
docker pull apache/kafka:3.9.1
docker run --rm --entrypoint /opt/kafka/bin/kafka-topics.sh apache/kafka:3.9.1 --version
```

## 3. Configure KRaft

Save as `infrastructure/kafka/docker-compose.yml`:

```yaml
name: marketpulse
services:
  kafka:
    image: apache/kafka:3.9.1
    container_name: marketpulse-kafka
    hostname: kafka
    ports:
      - "127.0.0.1:9092:9092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:29093
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENERS: INTERNAL://:29092,EXTERNAL://:9092,CONTROLLER://:29093
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:29092,EXTERNAL://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_DEFAULT_REPLICATION_FACTOR: 1
      KAFKA_MIN_INSYNC_REPLICAS: 1
      KAFKA_NUM_PARTITIONS: 6
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
      KAFKA_LOG_DIRS: /var/lib/kafka/data
      KAFKA_LOG_RETENTION_HOURS: 24
      KAFKA_LOG_SEGMENT_BYTES: 134217728
      KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS: 300000
      KAFKA_MESSAGE_MAX_BYTES: 17825792
      KAFKA_REPLICA_FETCH_MAX_BYTES: 18874368
      KAFKA_HEAP_OPTS: "-Xms512m -Xmx1g"
    mem_limit: 2g
    volumes:
      - kafka-data:/var/lib/kafka/data
    networks:
      - marketpulse-network
volumes:
  kafka-data:
networks:
  marketpulse-network:
    name: marketpulse-network
```

## 4. Start and verify

```bash
docker compose -f infrastructure/kafka/docker-compose.yml config
docker compose -f infrastructure/kafka/docker-compose.yml up -d
docker exec marketpulse-kafka /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server kafka:29092 describe --status
nc -4 -vz localhost 9092
docker stats --no-stream marketpulse-kafka
```

Host TCP connectivity is not a Kafka protocol test. Internal clients use `kafka:29092`, host clients `localhost:9092`. IPv6 localhost may fail because the published port binds IPv4.

For subsequent commands define this shell helper:

```bash
kafka() { docker exec -i marketpulse-kafka "/opt/kafka/bin/$1.sh" --bootstrap-server kafka:29092 "${@:2}"; }
```

## 5. Create topics

Save the following as `infrastructure/kafka/create-topics.sh` (or retain the existing equivalent):

```bash
#!/usr/bin/env bash
set -euo pipefail
create_topic() {
  docker exec marketpulse-kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:29092 --create --if-not-exists \
    --topic "$1" --partitions "$2" --replication-factor 1 \
    --config cleanup.policy=delete --config retention.ms="$3" \
    --config retention.bytes="$4" --config segment.bytes=134217728 \
    --config segment.ms=3600000 --config max.message.bytes="$5"
}
create_topic market.raw.trades 6 86400000 536870912 1048576
create_topic market.raw.orderbook 6 86400000 1610612736 17825792
create_topic market.operational 1 86400000 268435456 1048576
create_topic market.dlq 1 259200000 536870912 17825792
```

```bash
chmod +x infrastructure/kafka/create-topics.sh
infrastructure/kafka/create-topics.sh
kafka kafka-topics --describe
```

Verify 14 application partitions, leader/replica/ISR 1 and all overrides. `--if-not-exists` does not reconcile configuration drift.

## 6. Validate a large snapshot

```bash
mkdir -p data/test
ADVANCED_FILE=data/raw/coinbase_advanced/events_20261212_062906_887429.jsonl
jq -c 'select(any(.payload.events[]?; .type == "snapshot" and .product_id == "BTC-USD")) | .payload' "$ADVANCED_FILE" | head -1 > data/test/btc_snapshot.json
kafka kafka-topics --create --topic market.test.large-message --partitions 1 --replication-factor 1 --config max.message.bytes=17825792 --config retention.ms=3600000
kafka kafka-console-producer --topic market.test.large-message --producer-property max.request.size=18874368 --producer-property acks=all --producer-property compression.type=none < data/test/btc_snapshot.json
kafka kafka-console-consumer --topic market.test.large-message --from-beginning --max-messages 1 --timeout-ms 15000 --consumer-property max.partition.fetch.bytes=18874368 --consumer-property fetch.max.bytes=33554432 > data/test/btc_snapshot_consumed.json
cmp data/test/btc_snapshot.json data/test/btc_snapshot_consumed.json
shasum -a 256 data/test/btc_snapshot*.json
wc -c data/test/btc_snapshot*.json
```

Expected matching files, 4,301,618 bytes each for the original experiment. The chosen capture or serialization may change size/hash. One successful record is not a full limit or throughput test.

## 7. Validate keyed messaging and independent groups

```bash
kafka kafka-topics --create --topic market.test.messaging --partitions 6 --replication-factor 1 --config retention.ms=3600000
kafka kafka-console-producer --topic market.test.messaging --property parse.key=true --property 'key.separator=|' --producer-property acks=all --producer-property enable.idempotence=true <<'DATA'
BTC-USD|{"sequence":1,"price":47535.21}
ETH-USD|{"sequence":1,"price":3200.15}
SOL-USD|{"sequence":1,"price":145.20}
BTC-USD|{"sequence":2,"price":47536.10}
ETH-USD|{"sequence":2,"price":3200.25}
BTC-USD|{"sequence":3,"price":47537.50}
DATA
kafka kafka-console-consumer --topic market.test.messaging --from-beginning --max-messages 6 --timeout-ms 15000 --property print.key=true --property print.partition=true --property print.offset=true
for GROUP in marketpulse-test-analytics marketpulse-test-archival; do
  kafka kafka-console-consumer --topic market.test.messaging --group "$GROUP" --from-beginning --timeout-ms 10000 --consumer-property auto.commit.interval.ms=1000
done
kafka kafka-consumer-groups --describe --group marketpulse-test-analytics --group marketpulse-test-archival
```

BTC P3, ETH P2, SOL P5. Both groups should commit offsets 0,0,2,3,0,1. Idle timeout is expected. Append order is per partition, not global.

## 8. Profile partition workloads

Use the existing `ingestion/profiling/partitioning.py` and `partition_profiler.py` implemented during Day 03. The partitioner uses Kafka Murmur2 (seed `0x9747B28C`, multiplier `0x5BD1E995`, little-endian blocks, 32-bit arithmetic), then `(hash & 0x7fffffff) % partitions`. Profiler reads JSONL payloads, counts market records, compact UTF-8 bytes, snapshot levels and incremental updates per partition, and reports skipped and multi-product envelopes. For multi-product envelopes the simulation groups events by product; this is not a production routing decision.

```bash
python -m ingestion.profiling.partitioning
EXCHANGE_FILE=data/raw/coinbase/events_20261211_072353_010398.jsonl
ADVANCED_FILE=data/raw/coinbase_advanced/events_20261212_062906_887429.jsonl
for FILE in "$EXCHANGE_FILE" "$ADVANCED_FILE"; do
  for N in 3 6 12; do
    python -m ingestion.profiling.partition_profiler "$FILE" --partitions "$N"
  done
done
```

Do not select the newest file blindly: a short regression capture may be newer than the benchmark. Compare results with [benchmark report]({{ '/benchmarks/day-03-partitioning/' | relative_url }}). Retain six partitions provisionally.

## 9. Validate retention and restart persistence

```bash
docker inspect marketpulse-kafka --format '{{json .Mounts}}' | jq
kafka kafka-metadata-quorum describe --status
kafka kafka-get-offsets --topic market.test.messaging --time -2
kafka kafka-get-offsets --topic market.test.messaging
```

If earliest equals latest on all partitions, no test records remain. The actual one-hour retention expired the first batch during Day 03. Retention is asynchronous and segment-based; do not assume exact expiration timing. Extend retention before publishing fresh records:

```bash
kafka kafka-configs --entity-type topics --entity-name market.test.messaging --alter --add-config retention.ms=86400000
kafka kafka-console-producer --topic market.test.messaging --property parse.key=true --property 'key.separator=|' --producer-property acks=all --producer-property enable.idempotence=true <<'DATA'
BTC-USD|{"sequence":4,"price":47538.10}
ETH-USD|{"sequence":3,"price":3200.35}
SOL-USD|{"sequence":2,"price":145.30}
BTC-USD|{"sequence":5,"price":47539.20}
ETH-USD|{"sequence":4,"price":3200.45}
BTC-USD|{"sequence":6,"price":47540.50}
DATA
for GROUP in marketpulse-test-analytics marketpulse-test-archival; do
  kafka kafka-console-consumer --topic market.test.messaging --group "$GROUP" --timeout-ms 10000 --consumer-property auto.commit.interval.ms=1000 --property print.key=true --property print.partition=true --property print.offset=true
done
kafka kafka-consumer-groups --describe --group marketpulse-test-analytics --group marketpulse-test-archival
```

Expected new committed offsets 0,0,4,6,0,2, zero lag. If original records have not expired, both groups still resume at the old committed offsets, but a fresh reader can see both batches; adjust expected record count accordingly. Record earliest/latest offsets and available payloads before restart.

```bash
kafka kafka-get-offsets --topic market.test.messaging --time -2
kafka kafka-get-offsets --topic market.test.messaging
docker restart marketpulse-kafka
docker ps --filter name=marketpulse-kafka
docker logs --tail 50 marketpulse-kafka
kafka kafka-metadata-quorum describe --status
kafka kafka-topics --list
kafka kafka-console-consumer --topic market.test.messaging --from-beginning --max-messages 6 --timeout-ms 15000 --property print.key=true --property print.partition=true --property print.offset=true
kafka kafka-consumer-groups --describe --group marketpulse-test-analytics --group marketpulse-test-archival
```

For the actual expired-first-batch case, six retained records must match keys, payloads and offsets; both named groups retain committed positions. Cluster ID unchanged, epoch may increase. Never use `docker compose down -v` for this test. This tests controlled restart only, not container replacement or crash recovery.

## 10. Document and commit

Add journal, recipe, benchmark and ADR; update navigation using the bundle integration instructions. Review staged files and exclude raw captures, secrets and generated data.

```bash
git status --short
git add infrastructure/kafka ingestion/profiling/partitioning.py ingestion/profiling/partition_profiler.py docs
git diff --cached --stat
git commit -m "Day 03: Kafka infrastructure, partition engineering and persistence tests"
```

Next: Python producer integration and measured live/replay throughput.
