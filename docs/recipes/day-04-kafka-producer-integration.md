---
layout: page
title: "Day 04 — Kafka Producer Integration: Step-by-Step Guide"
permalink: /recipes/day-04-kafka-producer-integration/
---

## Purpose

Integrate the MarketPulse live market data connectors with Kafka using reusable routing, publishing, and observability components.

## Prerequisites

- Completed Day 01 project setup.
- Completed Day 02 and Day 02B source profiling.
- Completed Day 03 Kafka infrastructure.
- Active Python virtual environment.
- Running local Kafka broker.

Execute commands from the MarketPulse project root unless otherwise specified.

## Step 1 — Install Kafka Client

```bash
python -m pip install --only-binary=:all: confluent-kafka
python -m pip freeze > requirements.txt
```

Verify the Python client and native library versions:

```bash
python -c "import confluent_kafka as k; print(k.__version__); print(k.libversion())"
```

Observed versions:

- confluent-kafka: 2.16.2
- librdkafka: 2.16.0

## Step 2 — Verify Broker Connectivity

Ensure the external advertised listener in the Kafka Docker Compose configuration uses:

```yaml
KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:29092,EXTERNAL://127.0.0.1:9092
```

Apply configuration changes without deleting persistent volumes:

```bash
docker compose -f infrastructure/kafka/docker-compose.yml up -d
```

Verify connectivity using the Python AdminClient:

```python
from confluent_kafka.admin import AdminClient

admin = AdminClient({
    "bootstrap.servers": "127.0.0.1:9092"
})

metadata = admin.list_topics(timeout=10)

print(metadata.cluster_id)

for broker in metadata.brokers.values():
    print(broker.id, broker.host, broker.port)

for topic, details in metadata.topics.items():
    print(topic, len(details.partitions))
```

Confirm that the expected broker and topics are available.

## Step 3 — Configure the Producer

Create `ingestion/config/kafka.json`:

```json
{
  "bootstrap.servers": "127.0.0.1:9092",
  "client.id": "marketpulse-ingestion",
  "acks": "all",
  "enable.idempotence": true,
  "max.in.flight.requests.per.connection": 5,
  "partitioner": "murmur2_random",
  "message.max.bytes": 16777216,
  "compression.type": "lz4",
  "linger.ms": 5,
  "batch.size": 131072,
  "queue.buffering.max.messages": 100000,
  "queue.buffering.max.kbytes": 131072,
  "delivery.timeout.ms": 120000,
  "request.timeout.ms": 30000,
  "statistics.interval.ms": 10000,
  "allow.auto.create.topics": false
}
```

This is the initial functional configuration. Do not tune individual parameters without an identified system-level requirement.

## Step 4 — Implement KafkaSink

Source file:

```text
ingestion/producers/kafka_sink.py
```

Required behavior:

1. Initialize the configured confluent-kafka Producer.
2. Serialize routed payloads as UTF-8 JSON.
3. Publish records asynchronously using the supplied topic and key.
4. Track enqueue and delivery results independently.
5. Handle full producer queues with bounded asynchronous waiting.
6. Service callbacks using producer polling.
7. Flush outstanding records during shutdown.
8. Report unresolved or failed deliveries.

Run the integration test:

```bash
PYTHONPATH=. python tests/integration/test_kafka_sink.py
```

Expected result:

```text
Enqueued: 300
Delivered: 300
Failed: 0
Rejected: 0
Pending: 0
```

The test requires the market.test.messaging topic created during Day 03.

## Step 5 — Implement MessageRouter

Source file:

```text
ingestion/producers/message_router.py
```

The router accepts a source identifier, original source payload, and optional ingestion timestamp.

It returns a routed message containing:

- Kafka topic.
- Kafka message key.
- Versioned source envelope.

Route Exchange market records to market.raw.trades and Advanced Trade Level 2 records to market.raw.orderbook.

Route heartbeats and control messages to market.operational.

Route unsupported message structures to market.dlq.

Preserve the complete original payload.

Run routing unit tests:

```bash
python -m pytest tests/unit/test_message_router.py -q
```

Observed result: 25 tests passed.

Historical routing validation is available in:

```text
ingestion/validation/validate_routing.py
```

Use the Day 02 and Day 02B JSONL captures as regression fixtures when changing routing behavior.

## Step 6 — Implement Delivery Observability

Source files:

```text
ingestion/profiling/latency_tracker.py
ingestion/producers/kafka_sink.py
```

Collect:

- Enqueued, delivered, failed, rejected, and pending counts.
- Per-topic delivery totals.
- Pending high-water mark.
- Queue-full events and backpressure waiting time.
- Delivery latency mean, maximum, p50, p95, and p99.
- Native librdkafka statistics.

Run latency tracker tests:

```bash
python -m pytest tests/unit/test_latency_tracker.py -q
```

Observed result: 8 tests passed.

The paced observability experiment is retained at:

```text
tests/integration/test_kafka_observability.py
```

Run it when validating changes to producer instrumentation:

```bash
PYTHONPATH=. python tests/integration/test_kafka_observability.py
```

Extended producer performance experiments are deferred until the complete pipeline exists.

## Step 7 — Share Ingestion Timestamps

Update FileSink.write() to accept an optional ingested_at timestamp.

When receiving a WebSocket message, generate a single UTC timestamp and pass it to both FileSink and MessageRouter.

This preserves a common application ingestion timestamp across local and Kafka records.

The exchange-provided event timestamp remains unchanged inside the source payload.

## Step 8 — Integrate Coinbase Exchange

Source file:

```text
ingestion/connectors/coinbase.py
```

Integrate MessageRouter and KafkaSink behind an optional --kafka command-line flag.

Preserve:

- SSL certificate configuration.
- Existing subscription validation.
- Local file capture.
- Source profiling.
- Original source payloads.

Use a scoped asyncio.timeout context to distinguish capture expiration from internal timeouts.

On shutdown, stop receiving messages, close the local capture, stop and await the polling task, flush the Kafka producer, and generate the final session summary.

Run the live connector:

```bash
python -m ingestion.connectors.coinbase \
  --duration_seconds 30 \
  --kafka
```

Read a small sample of Kafka records:

```bash
docker exec marketpulse-kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 \
  --topic market.raw.trades \
  --from-beginning \
  --max-messages 3 \
  --property print.key=true \
  --timeout-ms 10000
```

Verify the expected source envelope and product keys.

Note that --from-beginning may retrieve records from earlier retained sessions.

## Step 9 — Integrate Coinbase Advanced Trade

Source file:

```text
ingestion/connectors/coinbase_advanced.py
```

Reuse the Exchange integration pattern.

Preserve the 16 MiB WebSocket message limit and channel-specific subscription behavior.

Track initialized products and verify that each requested Level 2 product receives at least one snapshot.

Run the connector:

```bash
python -m ingestion.connectors.coinbase_advanced \
  --duration_seconds 30 \
  --kafka
```

Read compact representations of order book records:

```bash
docker exec marketpulse-kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 \
  --topic market.raw.orderbook \
  --from-beginning \
  --max-messages 5 \
  --consumer-property max.partition.fetch.bytes=18874368 \
  --consumer-property fetch.max.bytes=33554432 \
  --timeout-ms 10000 \
  | jq -c '{
      source,
      ingested_at,
      channel: .payload.channel,
      sequence_num: .payload.sequence_num,
      events: [
        .payload.events[] | {
          type,
          product_id,
          levels: (.updates | length)
        }
      ]
    }'
```

This avoids printing complete multi-megabyte snapshots to the terminal.

## Step 10 — Concurrent Functional Validation

Open two terminals with the Python virtual environment activated.

Terminal 1:

```bash
python -m ingestion.connectors.coinbase \
  --duration_seconds 30 \
  --kafka
```

Terminal 2:

```bash
python -m ingestion.connectors.coinbase_advanced \
  --duration_seconds 30 \
  --kafka
```

Start both within a few seconds of each other.

Confirm:

- Both captures complete.
- Exchange subscriptions are confirmed.
- All configured Advanced Trade products initialize.
- Enqueued and delivered counts match.
- Failed, rejected, and pending counts are zero.
- No unexpected DLQ records are reported.

Observed combined result: 4,913 acknowledged messages with zero reported delivery failures.

## File-Only Mode

Both connectors retain their original capture-only interface.

```bash
python -m ingestion.connectors.coinbase \
  --duration_seconds 10
```

```bash
python -m ingestion.connectors.coinbase_advanced \
  --duration_seconds 10
```

These commands are retained as compatibility checks. Their post-integration execution was not independently confirmed during Day 04.

## Completion Criteria

The ingestion layer is functionally complete when both live connectors can publish successfully to the shared Kafka broker and terminate without unresolved producer deliveries.

This does not require exhaustive performance characterization.

Proceed to Apache Flink integration.
