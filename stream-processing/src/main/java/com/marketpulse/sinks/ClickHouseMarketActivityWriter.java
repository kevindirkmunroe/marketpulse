package com.marketpulse.sinks;

import com.marketpulse.model.MarketActivity;

import org.apache.flink.api.connector.sink2.SinkWriter;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;

public class ClickHouseMarketActivityWriter
        implements SinkWriter<MarketActivity> {

    private static final int DECIMAL_PRECISION = 38;
    private static final int DECIMAL_SCALE = 18;

    private final HttpClient client;
    private final URI endpoint;
    private final String authorization;

    public ClickHouseMarketActivityWriter() {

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
    public void write(MarketActivity value, Context context)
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

    static String buildInsert(MarketActivity value) {

        if (value == null) {
            throw new IllegalArgumentException(
                    "MarketActivity must not be null");
        }

        if (value.productId == null ||
                !value.productId.matches("[A-Z0-9]+-[A-Z0-9]+")) {

            throw new IllegalArgumentException(
                    "Invalid product ID");
        }

        if (value.tradeCount <= 0) {
            throw new IllegalArgumentException(
                    "Trade count must be positive");
        }

        if (value.windowEnd <= value.windowStart) {
            throw new IllegalArgumentException(
                    "Invalid window boundaries");
        }

        return """
                INSERT INTO marketpulse.market_activity
                    (product_id, window_start, window_end,
                     trade_count, base_volume, quote_volume,
                     min_price, max_price, price_range, vwap)
                SELECT
                    '%s',
                    fromUnixTimestamp64Milli(%d, 'UTC'),
                    fromUnixTimestamp64Milli(%d, 'UTC'),
                    %d,
                    toDecimal128('%s', 18),
                    toDecimal128('%s', 18),
                    toDecimal128('%s', 18),
                    toDecimal128('%s', 18),
                    toDecimal128('%s', 18),
                    toDecimal128('%s', 18)
                """.formatted(
                value.productId,
                value.windowStart,
                value.windowEnd,
                value.tradeCount,
                decimalString("base_volume", value.baseVolume, false),
                decimalString("quote_volume", value.quoteVolume, false),
                decimalString("min_price", value.minPrice, false),
                decimalString("max_price", value.maxPrice, false),
                decimalString("price_range", value.priceRange, true),
                decimalString("vwap", value.vwap, false));
    }

    private static String decimalString(
            String field,
            BigDecimal value,
            boolean allowZero) {

        if (value == null) {
            throw new IllegalArgumentException(
                    field + " must not be null");
        }

        if (value.signum() < 0 ||
                (!allowZero && value.signum() == 0)) {

            throw new IllegalArgumentException(
                    "Invalid value for " + field);
        }

        BigDecimal scaled;

        try {
            scaled = value.setScale(
                    DECIMAL_SCALE,
                    RoundingMode.UNNECESSARY);

        } catch (ArithmeticException e) {

            throw new IllegalArgumentException(
                    field + " exceeds supported decimal scale", e);
        }

        if (scaled.precision() > DECIMAL_PRECISION) {
            throw new IllegalArgumentException(
                    field + " exceeds supported decimal precision");
        }

        return scaled.toPlainString();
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
