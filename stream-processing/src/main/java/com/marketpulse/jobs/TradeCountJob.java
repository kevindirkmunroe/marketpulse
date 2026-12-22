package com.marketpulse.jobs;

import com.marketpulse.model.TradeEvent;
import com.marketpulse.serialization.TradeEventFlatMap;
import com.marketpulse.model.TradeCount;
import com.marketpulse.aggregation.TradeCountAggregate;
import com.marketpulse.aggregation.TradeCountWindowFunction;

import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;

import java.time.Duration;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import com.marketpulse.sinks.ClickHouseTradeCountSink;

public class TradeCountJob {

        private static final String BOOTSTRAP_SERVERS = "kafka:29092";

        private static final String TOPIC = "market.raw.trades";

        private static final String GROUP_ID = "marketpulse-trade-count";

        public static void main(String[] args) throws Exception {

                StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

                env.setParallelism(1);

                KafkaSource<String> source = KafkaSource.<String>builder()
                                .setBootstrapServers(BOOTSTRAP_SERVERS)
                                .setTopics(TOPIC)
                                .setGroupId(GROUP_ID)
                                .setStartingOffsets(
                                                OffsetsInitializer.latest())
                                .setValueOnlyDeserializer(
                                                new SimpleStringSchema())
                                .build();

                DataStream<String> messages = env.fromSource(
                                source,
                                WatermarkStrategy.noWatermarks(),
                                "Coinbase Kafka Source");

                DataStream<TradeEvent> trades = messages
                                .flatMap(new TradeEventFlatMap())
                                .name("Parse and Filter Trades");

                DataStream<TradeCount> tradeCounts = trades
                                .keyBy(trade -> trade.productId)
                                .window(
                                                TumblingProcessingTimeWindows.of(
                                                                Duration.ofSeconds(10)))
                                .aggregate(
                                                new TradeCountAggregate(),
                                                new TradeCountWindowFunction())
                                .name("10-Second Trade Count");

                tradeCounts.print("COUNT");

                tradeCounts
                                .sinkTo(new ClickHouseTradeCountSink())
                                .name("ClickHouse Trade Count Sink");

                env.execute("MarketPulse Trade Count");
        }
}