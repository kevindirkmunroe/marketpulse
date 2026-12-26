docker exec -it marketpulse-clickhouse \
  clickhouse-client \
  --user grafana_reader \
  --password \
  --database marketpulse
