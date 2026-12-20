package com.marketpulse.aggregation;

import com.marketpulse.model.TradeEvent;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class TradeCountAggregateTest {

    private final TradeCountAggregate aggregate =
            new TradeCountAggregate();

    @Test
    void initializesAccumulatorToZero() {
        assertEquals(0L, aggregate.createAccumulator());
    }

    @Test
    void incrementsCountForSingleTrade() {
        Long accumulator = aggregate.createAccumulator();

        accumulator = aggregate.add(
                new TradeEvent(), accumulator
        );

        assertEquals(1L, accumulator);
    }

    @Test
    void countsMultipleTrades() {
        Long accumulator = aggregate.createAccumulator();

        for (int i = 0; i < 100; i++) {
            accumulator = aggregate.add(
                    new TradeEvent(), accumulator
            );
        }

        assertEquals(100L, accumulator);
    }

    @Test
    void returnsAccumulatorAsResult() {
        assertEquals(42L, aggregate.getResult(42L));
    }

    @Test
    void mergesAccumulators() {
        assertEquals(30L, aggregate.merge(10L, 20L));
    }

    @Test
    void maintainsIndependentAccumulators() {
        Long btcCount = aggregate.createAccumulator();
        Long ethCount = aggregate.createAccumulator();

        btcCount = aggregate.add(new TradeEvent(), btcCount);
        btcCount = aggregate.add(new TradeEvent(), btcCount);

        ethCount = aggregate.add(new TradeEvent(), ethCount);

        assertEquals(2L, btcCount);
        assertEquals(1L, ethCount);
    }
}
