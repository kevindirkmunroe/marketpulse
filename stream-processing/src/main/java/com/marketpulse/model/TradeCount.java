package com.marketpulse.model;

import java.io.Serializable;
import java.time.Instant;

public class TradeCount implements Serializable {

    public String productId;
    public long windowStart;
    public long windowEnd;
    public long count;

    public TradeCount() {
    }

    public TradeCount(
            String productId,
            long windowStart,
            long windowEnd,
            long count) {

        this.productId = productId;
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.count = count;
    }

    @Override
    public String toString() {
        return "TradeCount{" +
                "productId='" + productId + '\'' +
                ", windowStart=" +
                    Instant.ofEpochMilli(windowStart) +
                ", windowEnd=" +
                    Instant.ofEpochMilli(windowEnd) +
                ", count=" + count +
                '}';
    }
}
