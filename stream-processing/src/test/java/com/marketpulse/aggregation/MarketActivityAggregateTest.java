package com.marketpulse.aggregation;

import com.marketpulse.model.MarketActivity;
import com.marketpulse.model.MarketActivityAccumulator;
import com.marketpulse.model.TradeEvent;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.*;

class MarketActivityAggregateTest {

    private final MarketActivityAggregate aggregate = new MarketActivityAggregate();

    private TradeEvent trade(String price, String size) {

        return new TradeEvent(
                "BTC-USD",
                1L,
                new BigDecimal(price),
                new BigDecimal(size),
                "buy",
                "2026-12-23T12:00:00Z",
                "2026-12-23T12:00:00Z");
    }

    private void assertDecimal(
            String expected,
            BigDecimal actual) {

        assertEquals(
                0,
                new BigDecimal(expected).compareTo(actual),
                "Expected " + expected + ", got " + actual);
    }

    @Test
    void testEmptyAccumulator() {

        MarketActivityAccumulator acc = aggregate.createAccumulator();

        assertEquals(0L, acc.tradeCount);
        assertDecimal("0", acc.baseVolume);
        assertDecimal("0", acc.quoteVolume);

        assertNull(acc.minPrice);
        assertNull(acc.maxPrice);
    }

    @Test
    void testMultipleTrades() {

        MarketActivityAccumulator acc = aggregate.createAccumulator();

        aggregate.add(trade("100", "2"), acc);
        aggregate.add(trade("102", "1"), acc);
        aggregate.add(trade("98", "3"), acc);

        MarketActivity result = new MarketActivity(
                "BTC-USD", 0L, 10000L,
                aggregate.getResult(acc));

        assertEquals(3L, result.tradeCount);

        assertDecimal("6", result.baseVolume);
        assertDecimal("596", result.quoteVolume);

        assertDecimal("98", result.minPrice);
        assertDecimal("102", result.maxPrice);
        assertDecimal("4", result.priceRange);

        assertDecimal(
                "99.333333333333333333",
                result.vwap);

        assertEquals("BTC-USD", result.productId);
        assertEquals(0L, result.windowStart);
        assertEquals(10000L, result.windowEnd);
    }

    @Test
    void testSmallDecimalValues() {

        MarketActivityAccumulator acc = aggregate.createAccumulator();

        aggregate.add(
                trade("0.00001234", "0.00000001"),
                acc);

        MarketActivity result = new MarketActivity(
                "BTC-USD", 0L, 10000L, acc);

        assertEquals(1L, result.tradeCount);

        assertDecimal("0.00000001", result.baseVolume);

        assertDecimal(
                "0.0000000000001234",
                result.quoteVolume);

        assertDecimal("0.00001234", result.minPrice);
        assertDecimal("0.00001234", result.maxPrice);
        assertDecimal("0.00001234", result.vwap);
        assertDecimal("0", result.priceRange);
    }

    @Test
    void testMergeAccumulators() {

        MarketActivityAccumulator a = aggregate.createAccumulator();

        MarketActivityAccumulator b = aggregate.createAccumulator();

        aggregate.add(trade("100", "2"), a);
        aggregate.add(trade("102", "1"), a);

        aggregate.add(trade("98", "3"), b);

        MarketActivityAccumulator merged = aggregate.merge(a, b);

        MarketActivity result = new MarketActivity(
                "BTC-USD", 0L, 10000L, merged);

        assertEquals(3L, result.tradeCount);
        assertDecimal("6", result.baseVolume);
        assertDecimal("596", result.quoteVolume);
        assertDecimal("98", result.minPrice);
        assertDecimal("102", result.maxPrice);
        assertDecimal("4", result.priceRange);
        assertDecimal(
                "99.333333333333333333",
                result.vwap);
    }

    @Test
    void testMergeWithEmptyAccumulator() {

        MarketActivityAccumulator a = aggregate.createAccumulator();

        MarketActivityAccumulator b = aggregate.createAccumulator();

        aggregate.add(trade("100", "2"), b);

        MarketActivityAccumulator merged = aggregate.merge(a, b);

        assertEquals(1L, merged.tradeCount);
        assertDecimal("2", merged.baseVolume);
        assertDecimal("200", merged.quoteVolume);
        assertDecimal("100", merged.minPrice);
        assertDecimal("100", merged.maxPrice);
    }

    @Test
    void testRejectInvalidTrade() {

        MarketActivityAccumulator acc = aggregate.createAccumulator();

        assertThrows(
                IllegalArgumentException.class,
                () -> aggregate.add(trade("100", "0"), acc));

        assertThrows(
                IllegalArgumentException.class,
                () -> aggregate.add(trade("-100", "2"), acc));
    }

    @Test
    void testRejectEmptyMarketActivity() {

        MarketActivityAccumulator acc = aggregate.createAccumulator();

        assertThrows(
                IllegalArgumentException.class,
                () -> new MarketActivity(
                        "BTC-USD", 0L, 10000L, acc));
    }
}
