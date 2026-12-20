package com.marketpulse.serialization;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketpulse.model.TradeEvent;

import java.math.BigDecimal;
import java.util.Optional;

public class TradeEventParser {

    private final ObjectMapper mapper = new ObjectMapper();

    public Optional<TradeEvent> parse(String message)
            throws Exception {

        JsonNode envelope = mapper.readTree(message);

        if (envelope == null || !envelope.isObject()) {
            throw new IllegalArgumentException(
                    "Invalid source envelope");
        }

        if (envelope.path("schema_version").asInt(-1) != 1) {
            throw new IllegalArgumentException(
                    "Unsupported schema version");
        }

        if (!"coinbase_exchange".equals(
                envelope.path("source").asText())) {
            throw new IllegalArgumentException(
                    "Unsupported source");
        }

        JsonNode payload = envelope.path("payload");

        if (!payload.isObject()) {
            throw new IllegalArgumentException(
                    "Missing or invalid payload");
        }

        String type = requiredText(payload, "type");

        if (!"match".equals(type)) {
            return Optional.empty();
        }

        JsonNode tradeId = payload.path("trade_id");

        if (!tradeId.isIntegralNumber()
                || !tradeId.canConvertToLong()) {
            throw new IllegalArgumentException(
                    "Invalid trade_id");
        }

        TradeEvent trade = new TradeEvent(
                requiredText(payload, "product_id"),
                tradeId.longValue(),
                new BigDecimal(requiredText(payload, "price")),
                new BigDecimal(requiredText(payload, "size")),
                requiredText(payload, "side"),
                requiredText(payload, "time"),
                requiredText(envelope, "ingested_at"));

        return Optional.of(trade);
    }

    private String requiredText(JsonNode node, String field) {

        JsonNode value = node.path(field);

        if (!value.isTextual()
                || value.asText().isBlank()) {
            throw new IllegalArgumentException(
                    "Missing or invalid field: " + field);
        }

        return value.asText();
    }
}
