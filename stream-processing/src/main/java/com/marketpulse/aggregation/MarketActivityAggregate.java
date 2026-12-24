package com.marketpulse.aggregation;

import com.marketpulse.model.MarketActivityAccumulator;
import com.marketpulse.model.TradeEvent;

import org.apache.flink.api.common.functions.AggregateFunction;

import java.math.BigDecimal;

public class MarketActivityAggregate
        implements AggregateFunction<TradeEvent, MarketActivityAccumulator, MarketActivityAccumulator> {

    @Override
    public MarketActivityAccumulator createAccumulator() {
        return new MarketActivityAccumulator();
    }

    @Override
    public MarketActivityAccumulator add(
            TradeEvent event,
            MarketActivityAccumulator acc) {

        if (event.price == null || event.price.signum() <= 0 ||
                event.size == null || event.size.signum() <= 0) {
            throw new IllegalArgumentException(
                    "Trade price and size must be positive");
        }

        acc.tradeCount++;

        acc.baseVolume = acc.baseVolume.add(event.size);

        BigDecimal notional = event.price.multiply(event.size);

        acc.quoteVolume = acc.quoteVolume.add(notional);

        acc.minPrice = minimum(acc.minPrice, event.price);

        acc.maxPrice = maximum(acc.maxPrice, event.price);

        return acc;
    }

    @Override
    public MarketActivityAccumulator getResult(
            MarketActivityAccumulator acc) {

        return acc;
    }

    @Override
    public MarketActivityAccumulator merge(
            MarketActivityAccumulator a,
            MarketActivityAccumulator b) {

        MarketActivityAccumulator merged = new MarketActivityAccumulator();

        merged.tradeCount = a.tradeCount + b.tradeCount;

        merged.baseVolume = a.baseVolume.add(b.baseVolume);

        merged.quoteVolume = a.quoteVolume.add(b.quoteVolume);

        merged.minPrice = minimum(a.minPrice, b.minPrice);

        merged.maxPrice = maximum(a.maxPrice, b.maxPrice);

        return merged;
    }

    private BigDecimal minimum(BigDecimal a, BigDecimal b) {
        if (a == null)
            return b;
        if (b == null)
            return a;
        return a.min(b);
    }

    private BigDecimal maximum(BigDecimal a, BigDecimal b) {
        if (a == null)
            return b;
        if (b == null)
            return a;
        return a.max(b);
    }
}