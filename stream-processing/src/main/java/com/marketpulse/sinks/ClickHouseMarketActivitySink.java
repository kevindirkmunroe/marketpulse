package com.marketpulse.sinks;

import com.marketpulse.model.MarketActivity;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;

import java.io.IOException;

public class ClickHouseMarketActivitySink
        implements Sink<MarketActivity> {

    @Override
    public SinkWriter<MarketActivity> createWriter(
            WriterInitContext context) throws IOException {

        return new ClickHouseMarketActivityWriter();
    }
}
