package com.marketpulse.sinks;

import com.marketpulse.model.TradeCount;
import org.apache.flink.api.connector.sink2.SinkWriter;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;

public class ClickHouseTradeCountWriter
                implements SinkWriter<TradeCount> {

        private final HttpClient client;
        private final URI endpoint;
        private final String authorization;

        public ClickHouseTradeCountWriter() {

                String url = requireEnvironment("CLICKHOUSE_URL");
                String user = requireEnvironment("CLICKHOUSE_USER");
                String password = requireEnvironment("CLICKHOUSE_PASSWORD");

                this.endpoint = URI.create(url);

                this.authorization = "Basic " +
                                Base64.getEncoder().encodeToString(
                                                (user + ":" + password)
                                                                .getBytes(StandardCharsets.UTF_8));

                this.client = HttpClient.newBuilder()
                                .connectTimeout(Duration.ofSeconds(5))
                                .build();
        }

        @Override
        public void write(TradeCount value, Context context)
                        throws IOException, InterruptedException {

                String sql = buildInsert(value);

                HttpRequest request = HttpRequest.newBuilder()
                                .uri(endpoint)
                                .timeout(Duration.ofSeconds(10))
                                .header("Authorization", authorization)
                                .header("Content-Type", "text/plain; charset=utf-8")
                                .POST(HttpRequest.BodyPublishers.ofString(
                                                sql, StandardCharsets.UTF_8))
                                .build();

                HttpResponse<String> response = client.send(
                                request,
                                HttpResponse.BodyHandlers.ofString());

                if (response.statusCode() != 200) {
                        throw new IOException(
                                        "ClickHouse insert failed. HTTP status: "
                                                        + response.statusCode()
                                                        + ", response: "
                                                        + response.body());
                }
        }

        static String buildInsert(TradeCount value) {

                if (value == null) {
                        throw new IllegalArgumentException(
                                        "TradeCount must not be null");
                }

                if (value.productId == null ||
                                !value.productId.matches("[A-Z0-9]+-[A-Z0-9]+")) {

                        throw new IllegalArgumentException(
                                        "Invalid product ID");
                }

                if (value.count < 0) {
                        throw new IllegalArgumentException(
                                        "Trade count cannot be negative");
                }

                if (value.windowEnd <= value.windowStart) {
                        throw new IllegalArgumentException(
                                        "Invalid window boundaries");
                }

                return """
                                INSERT INTO marketpulse.trade_counts
                                    (product_id, window_start,
                                     window_end, trade_count)
                                SELECT
                                    '%s',
                                    fromUnixTimestamp64Milli(%d, 'UTC'),
                                    fromUnixTimestamp64Milli(%d, 'UTC'),
                                    %d
                                """.formatted(
                                value.productId,
                                value.windowStart,
                                value.windowEnd,
                                value.count);
        }

        private static String requireEnvironment(String name) {

                String value = System.getenv(name);

                if (value == null || value.isBlank()) {
                        throw new IllegalStateException(
                                        "Missing environment variable: " + name);
                }

                return value;
        }

        @Override
        public void flush(boolean endOfInput) {
                // Synchronous writes: no buffered records to flush.
        }

        @Override
        public void close() {
                // No explicitly closeable resources in Java 17 HttpClient.
        }
}
