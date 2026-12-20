package com.marketpulse.serialization;

import com.marketpulse.model.TradeEvent;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.*;

class TradeEventParserTest {

        private final TradeEventParser parser = new TradeEventParser();

        private static final String MATCH = """
                        {
                          "schema_version": 1,
                          "source": "coinbase_exchange",
                          "ingested_at": "2026-12-20T00:38:24.641434+00:00",
                          "payload": {
                            "type": "match",
                            "trade_id": 203653339,
                            "side": "buy",
                            "size": "15.20725583",
                            "price": "43.408",
                            "product_id": "LTC-USD",
                            "sequence": 25832780026,
                            "time": "2026-12-20T00:38:24.656304Z"
                          }
                        }
                        """;

        @Test
        void parsesMatchEvent() throws Exception {

                TradeEvent trade = parser.parse(MATCH).orElseThrow();

                assertEquals("LTC-USD", trade.productId);
                assertEquals(203653339L, trade.tradeId);
                assertEquals(new BigDecimal("43.408"), trade.price);
                assertEquals(new BigDecimal("15.20725583"), trade.size);
                assertEquals("buy", trade.side);
                assertEquals(
                                "2026-12-20T00:38:24.656304Z",
                                trade.eventTime);
                assertEquals(
                                "2026-12-20T00:38:24.641434+00:00",
                                trade.ingestedAt);
        }

        @Test
        void filtersTickerEvent() throws Exception {

                String ticker = MATCH.replace(
                                "\"match\"", "\"ticker\"");

                assertTrue(parser.parse(ticker).isEmpty());
        }

        @Test
        void filtersLastMatchEvent() throws Exception {

                String lastMatch = MATCH.replace(
                                "\"match\"", "\"last_match\"");

                assertTrue(parser.parse(lastMatch).isEmpty());
        }

        @Test
        void rejectsMalformedJson() {

                assertThrows(
                                Exception.class,
                                () -> parser.parse("{invalid"));
        }

        @Test
        void rejectsUnsupportedSource() {

                String invalid = MATCH.replace(
                                "coinbase_exchange", "unknown_source");

                assertThrows(
                                IllegalArgumentException.class,
                                () -> parser.parse(invalid));
        }

        @Test
        void rejectsMissingProductId() {

                String invalid = MATCH.replace(
                                "\"product_id\"", "\"unknown_field\"");

                assertThrows(
                                IllegalArgumentException.class,
                                () -> parser.parse(invalid));
        }

        @Test
        void rejectsInvalidPrice() {

                String invalid = MATCH.replace(
                                "\"43.408\"", "\"not-a-number\"");

                assertThrows(
                                NumberFormatException.class,
                                () -> parser.parse(invalid));
        }

        @Test
        void rejectsUnsupportedSchemaVersion() {

                String invalid = MATCH.replace(
                                "\"schema_version\": 1",
                                "\"schema_version\": 2");

                assertThrows(
                                IllegalArgumentException.class,
                                () -> parser.parse(invalid));
        }
}
