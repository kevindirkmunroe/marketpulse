package com.marketpulse.aggregation;

import com.marketpulse.model.TradeCount;

import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

public class TradeCountWindowFunction
        extends ProcessWindowFunction<
                Long, TradeCount, String, TimeWindow> {

    @Override
    public void process(
            String productId,
            Context context,
            Iterable<Long> counts,
            Collector<TradeCount> out) {

        long count = counts.iterator().next();

        out.collect(new TradeCount(
                productId,
                context.window().getStart(),
                context.window().getEnd(),
                count
        ));
    }
}
