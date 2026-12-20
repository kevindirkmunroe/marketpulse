package com.marketpulse.aggregation;

import com.marketpulse.model.TradeEvent;
import org.apache.flink.api.common.functions.AggregateFunction;

public class TradeCountAggregate
        implements AggregateFunction<TradeEvent, Long, Long> {

    @Override
    public Long createAccumulator() {
        return 0L;
    }

    @Override
    public Long add(TradeEvent event, Long accumulator) {
        return accumulator + 1;
    }

    @Override
    public Long getResult(Long accumulator) {
        return accumulator;
    }

    @Override
    public Long merge(Long a, Long b) {
        return a + b;
    }
}
