package com.marketpulse.serialization;

import com.marketpulse.model.TradeEvent;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;

public class TradeEventFlatMap
        implements FlatMapFunction<String, TradeEvent> {

    private transient TradeEventParser parser;

    @Override
    public void flatMap(
            String message,
            Collector<TradeEvent> out) throws Exception {

        if (parser == null) {
            parser = new TradeEventParser();
        }

        parser.parse(message).ifPresent(out::collect);
    }
}