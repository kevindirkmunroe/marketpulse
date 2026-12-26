docker cp \
  stream-processing/target/marketpulse-stream-processing-0.1.0-SNAPSHOT.jar \
  marketpulse-flink-jobmanager:/tmp/marketpulse.jar;
docker exec marketpulse-flink-jobmanager \
  /opt/flink/bin/flink run -d \
  -c com.marketpulse.jobs.MarketActivityJob \
  /tmp/marketpulse.jar;
