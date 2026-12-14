#!/usr/bin/env bash

set -euo pipefail

CONTAINER="marketpulse-kafka"
BOOTSTRAP_SERVER="kafka:29092"
KAFKA_TOPICS="/opt/kafka/bin/kafka-topics.sh"

create_topic() {
    local topic="$1"
    local partitions="$2"
    local retention_ms="$3"
    local retention_bytes="$4"
    local max_message_bytes="$5"

    echo "Creating topic: $topic"

    docker exec "$CONTAINER" "$KAFKA_TOPICS" \
        --bootstrap-server "$BOOTSTRAP_SERVER" \
        --create \
        --if-not-exists \
        --topic "$topic" \
        --partitions "$partitions" \
        --replication-factor 1 \
        --config cleanup.policy=delete \
        --config retention.ms="$retention_ms" \
        --config retention.bytes="$retention_bytes" \
        --config segment.bytes=134217728 \
        --config segment.ms=3600000 \
        --config max.message.bytes="$max_message_bytes"
}

create_topic \
    market.raw.trades \
    6 \
    86400000 \
    536870912 \
    1048576

create_topic \
    market.raw.orderbook \
    6 \
    86400000 \
    1610612736 \
    17825792

create_topic \
    market.operational \
    1 \
    86400000 \
    268435456 \
    1048576

create_topic \
    market.dlq \
    1 \
    259200000 \
    536870912 \
    17825792

echo "Topic initialization complete."
