package com.marketpulse.sinks;

import com.marketpulse.model.TradeCount;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;

import java.io.IOException;

public class ClickHouseTradeCountSink
        implements Sink<TradeCount> {

    @Override
    public SinkWriter<TradeCount> createWriter(
            WriterInitContext context) throws IOException {

        return new ClickHouseTradeCountWriter();
    }
}
