package com.marketpulse.sinks;

import com.marketpulse.model.MarketActivity;
import com.marketpulse.model.MarketActivityAccumulator;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.*;

class ClickHouseMarketActivityWriterTest {

    private MarketActivity sampleActivity() {

        MarketActivityAccumulator acc = new MarketActivityAccumulator();

        acc.tradeCount = 3L;
        acc.baseVolume = new BigDecimal("6");
        acc.quoteVolume = new BigDecimal("596");
        acc.minPrice = new BigDecimal("98");
        acc.maxPrice = new BigDecimal("102");

        return new MarketActivity(
                "BTC-USD",
                1797854400000L,
                1797854410000L,
                acc);
    }

    @Test
    void testBuildInsert() {

        String sql = ClickHouseMarketActivityWriter
                .buildInsert(sampleActivity());

        assertTrue(sql.contains(
                "INSERT INTO marketpulse.market_activity"));

        assertTrue(sql.contains("'BTC-USD'"));

        assertTrue(sql.contains(
                "fromUnixTimestamp64Milli(1797854400000, 'UTC')"));

        assertTrue(sql.contains(
                "fromUnixTimestamp64Milli(1797854410000, 'UTC')"));

        assertTrue(sql.contains(
                "toDecimal128('6.000000000000000000', 18)"));

        assertTrue(sql.contains(
                "toDecimal128('596.000000000000000000', 18)"));

        assertTrue(sql.contains(
                "toDecimal128('98.000000000000000000', 18)"));

        assertTrue(sql.contains(
                "toDecimal128('102.000000000000000000', 18)"));

        assertTrue(sql.contains(
                "toDecimal128('4.000000000000000000', 18)"));

        assertTrue(sql.contains(
                "toDecimal128('99.333333333333333333', 18)"));
    }

    @Test
    void testPreserveSmallDecimal() {

        MarketActivity activity = sampleActivity();

        activity.baseVolume = new BigDecimal("0.0000000000001234");

        String sql = ClickHouseMarketActivityWriter
                .buildInsert(activity);

        assertTrue(sql.contains(
                "toDecimal128('0.000000000000123400', 18)"));
    }

    @Test
    void testRejectExcessiveScale() {

        MarketActivity activity = sampleActivity();

        activity.baseVolume = new BigDecimal("0.0000000000000000001");

        assertThrows(
                IllegalArgumentException.class,
                () -> ClickHouseMarketActivityWriter
                        .buildInsert(activity));
    }

    @Test
    void testRejectExcessivePrecision() {

        MarketActivity activity = sampleActivity();

        activity.quoteVolume = new BigDecimal("100000000000000000000");

        assertThrows(
                IllegalArgumentException.class,
                () -> ClickHouseMarketActivityWriter
                        .buildInsert(activity));
    }

    @Test
    void testAcceptZeroPriceRange() {

        MarketActivityAccumulator acc = new MarketActivityAccumulator();

        acc.tradeCount = 1L;
        acc.baseVolume = new BigDecimal("2");
        acc.quoteVolume = new BigDecimal("200");
        acc.minPrice = new BigDecimal("100");
        acc.maxPrice = new BigDecimal("100");

        MarketActivity activity = new MarketActivity(
                "BTC-USD", 0L, 10000L, acc);

        String sql = ClickHouseMarketActivityWriter
                .buildInsert(activity);

        assertTrue(sql.contains(
                "toDecimal128('0.000000000000000000', 18)"));
    }

    @Test
    void testRejectZeroBaseVolume() {

        MarketActivity activity = sampleActivity();

        activity.baseVolume = BigDecimal.ZERO;

        assertThrows(
                IllegalArgumentException.class,
                () -> ClickHouseMarketActivityWriter
                        .buildInsert(activity));
    }

    @Test
    void testRejectInvalidProductId() {

        MarketActivity activity = sampleActivity();

        activity.productId = "INVALID PRODUCT";

        assertThrows(
                IllegalArgumentException.class,
                () -> ClickHouseMarketActivityWriter
                        .buildInsert(activity));
    }
}