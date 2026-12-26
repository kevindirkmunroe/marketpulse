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

for command in nc curl jq; do
    if ! command -v "$command" >/dev/null 2>&1; then
        echo "ERROR: Required command not found: $command" >&2
        exit 1
    fi
done

# Validate all configurations before starting anything, without printing secrets.
docker compose -f "$KAFKA_COMPOSE" config --quiet
docker compose --env-file .env -f "$CLICKHOUSE_COMPOSE" config --quiet
docker compose --env-file .env -f "$FLINK_COMPOSE" config --quiet
docker compose --env-file .env -f "$GRAFANA_COMPOSE" config --quiet

wait_for() {
    local description="$1"
    shift
    local attempt
    for ((attempt=1; attempt<=45; attempt++)); do
        if "$@" >/dev/null 2>&1; then
            echo "$description ready."
            return 0
        fi
        sleep 2
    done
    echo "ERROR: Timed out waiting for $description. Check docker logs." >&2
    return 1
}

flink_ready() {
    curl -fsS --max-time 2 http://127.0.0.1:8081/overview |
        jq -e '.taskmanagers >= 1' >/dev/null
}

grafana_ready() {
    curl -fsS --max-time 2 http://127.0.0.1:3000/api/health |
        jq -e '.database == "ok"' >/dev/null
}

echo "Starting Kafka..."
docker compose -f "$KAFKA_COMPOSE" up -d
wait_for "Kafka TCP listener" nc -z -w 2 127.0.0.1 9092

echo "Starting ClickHouse..."
docker compose --env-file .env -f "$CLICKHOUSE_COMPOSE" up -d
wait_for "ClickHouse HTTP endpoint" curl -fsS --max-time 2 http://127.0.0.1:8123/ping

echo "Starting Flink..."
docker compose --env-file .env -f "$FLINK_COMPOSE" up -d
wait_for "Flink TaskManager registration" flink_ready

echo "Starting Grafana..."
docker compose --env-file .env -f "$GRAFANA_COMPOSE" up -d
wait_for "Grafana application health" grafana_ready

echo
echo "MarketPulse infrastructure is up."
docker ps --filter 'name=marketpulse-' --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}'
echo
echo "Flink dashboard: http://127.0.0.1:8081"
echo "ClickHouse HTTP: http://127.0.0.1:8123"
echo "Grafana dashboard: http://127.0.0.1:3000"
echo "Kafka bootstrap: 127.0.0.1:9092"
echo "Submit the Flink job and start the Python ingestion separately."
