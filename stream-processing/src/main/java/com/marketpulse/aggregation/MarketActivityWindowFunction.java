package com.marketpulse.aggregation;

import com.marketpulse.model.MarketActivity;
import com.marketpulse.model.MarketActivityAccumulator;

import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

public class MarketActivityWindowFunction
        extends ProcessWindowFunction<MarketActivityAccumulator, MarketActivity, String, TimeWindow> {

    @Override
    public void process(
            String productId,
            Context context,
            Iterable<MarketActivityAccumulator> results,
            Collector<MarketActivity> out) {

        MarketActivityAccumulator acc = results.iterator().next();

        out.collect(new MarketActivity(
                productId,
                context.window().getStart(),
                context.window().getEnd(),
                acc));
    }
}