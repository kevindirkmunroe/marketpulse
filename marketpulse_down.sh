#!/usr/bin/env bash
set -euo pipefail

# Keep this script in the MarketPulse repository root.
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

KAFKA_COMPOSE="infrastructure/kafka/docker-compose.yml"
CLICKHOUSE_COMPOSE="infrastructure/clickhouse/docker-compose.yml"
FLINK_COMPOSE="infrastructure/flink/docker-compose.yml"
GRAFANA_COMPOSE="infrastructure/monitoring/grafana/docker-compose.yml"

if ! docker info >/dev/null 2>&1; then
    echo "ERROR: Docker is unavailable. Start Docker Desktop and try again." >&2
    exit 1
fi

for file in "$KAFKA_COMPOSE" "$CLICKHOUSE_COMPOSE" \
    "$FLINK_COMPOSE" "$GRAFANA_COMPOSE" ".env"; do
    if [[ ! -f "$file" ]]; then
        echo "ERROR: Missing $file (run from the MarketPulse repository)." >&2
        exit 1
    fi
done

# Validate all configurations before shutting anything down.
docker compose -f "$KAFKA_COMPOSE" config --quiet
docker compose --env-file .env -f "$CLICKHOUSE_COMPOSE" config --quiet
docker compose --env-file .env -f "$FLINK_COMPOSE" config --quiet
docker compose --env-file .env -f "$GRAFANA_COMPOSE" config --quiet

echo "Shutting down Grafana..."
docker compose --env-file .env -f "$GRAFANA_COMPOSE" down

# Stop Python capture and allow Flink windows to finish before running this
# script. Container removal does not save Flink job state.
# Never use down -v: Kafka, ClickHouse and Grafana
# named volumes hold persistent data and configuration.
echo "Shutting down Flink..."
docker compose --env-file .env -f "$FLINK_COMPOSE" down

echo "Shutting down ClickHouse..."
docker compose --env-file .env -f "$CLICKHOUSE_COMPOSE" down

# Kafka owns the shared network, so remove it last.
echo "Shutting down Kafka..."
docker compose -f "$KAFKA_COMPOSE" down

echo
echo "MarketPulse infrastructure is down. Named data volumes preserved."
echo "Flink session jobs and temporary container files must be redeployed."
docker ps --filter 'name=marketpulse-' --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}'
