package com.marketpulse.sinks;

import com.marketpulse.model.TradeCount;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class ClickHouseTradeCountWriterTest {

    private static final long START = 1797854400000L;
    private static final long END = 1797854410000L;

    @Test
    void generatesValidInsert() {

        TradeCount value =
                new TradeCount("BTC-USD", START, END, 42);

        String sql =
                ClickHouseTradeCountWriter.buildInsert(value);

        assertTrue(sql.contains(
                "INSERT INTO marketpulse.trade_counts"));

        assertTrue(sql.contains("'BTC-USD'"));

        assertTrue(sql.contains(
                "fromUnixTimestamp64Milli(1797854400000, 'UTC')"));

        assertTrue(sql.contains(
                "fromUnixTimestamp64Milli(1797854410000, 'UTC')"));

        assertTrue(sql.strip().endsWith("42"));
    }

    @Test
    void preservesMillisecondPrecision() {

        TradeCount value = new TradeCount(
                "ETH-USD", START + 123, END + 123, 18);

        String sql =
                ClickHouseTradeCountWriter.buildInsert(value);

        assertTrue(sql.contains(
                "fromUnixTimestamp64Milli(1797854400123, 'UTC')"));

        assertTrue(sql.contains(
                "fromUnixTimestamp64Milli(1797854410123, 'UTC')"));
    }

    @Test
    void acceptsZeroTradeCount() {

        TradeCount value =
                new TradeCount("SOL-USD", START, END, 0);

        String sql =
                ClickHouseTradeCountWriter.buildInsert(value);

        assertTrue(sql.strip().endsWith("0"));
    }

    @Test
    void rejectsNullRecord() {

        assertThrows(
                IllegalArgumentException.class,
                () -> ClickHouseTradeCountWriter.buildInsert(null)
        );
    }

    @Test
    void rejectsNullProductId() {

        TradeCount value =
                new TradeCount(null, START, END, 42);

        assertThrows(
                IllegalArgumentException.class,
                () -> ClickHouseTradeCountWriter.buildInsert(value)
        );
    }

    @Test
    void rejectsInvalidProductId() {

        TradeCount value =
                new TradeCount("INVALID PRODUCT", START, END, 42);

        assertThrows(
                IllegalArgumentException.class,
                () -> ClickHouseTradeCountWriter.buildInsert(value)
        );
    }

    @Test
    void rejectsSqlInjectionAttempt() {

        TradeCount value = new TradeCount(
                "BTC-USD'; DROP TABLE trade_counts; --",
                START, END, 42);

        assertThrows(
                IllegalArgumentException.class,
                () -> ClickHouseTradeCountWriter.buildInsert(value)
        );
    }

    @Test
    void rejectsNegativeTradeCount() {

        TradeCount value =
                new TradeCount("BTC-USD", START, END, -1);

        assertThrows(
                IllegalArgumentException.class,
                () -> ClickHouseTradeCountWriter.buildInsert(value)
        );
    }

    @Test
    void rejectsZeroDurationWindow() {

        TradeCount value =
                new TradeCount("BTC-USD", START, START, 42);

        assertThrows(
                IllegalArgumentException.class,
                () -> ClickHouseTradeCountWriter.buildInsert(value)
        );
    }

    @Test
    void rejectsReversedWindowBoundaries() {

        TradeCount value =
                new TradeCount("BTC-USD", END, START, 42);

        assertThrows(
                IllegalArgumentException.class,
                () -> ClickHouseTradeCountWriter.buildInsert(value)
        );
    }
}
