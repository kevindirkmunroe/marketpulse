package com.marketpulse.model;

import java.io.Serializable;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;

public class MarketActivity implements Serializable {

    public String productId;

    public long windowStart;
    public long windowEnd;

    public long tradeCount;

    public BigDecimal baseVolume;
    public BigDecimal quoteVolume;

    public BigDecimal minPrice;
    public BigDecimal maxPrice;
    public BigDecimal priceRange;

    public BigDecimal vwap;

    public MarketActivity() {
    }

    public MarketActivity(
            String productId,
            long windowStart,
            long windowEnd,
            MarketActivityAccumulator acc) {

        if (acc.tradeCount <= 0 ||
                acc.baseVolume.signum() <= 0) {
            throw new IllegalArgumentException(
                    "Cannot create market activity from empty accumulator");
        }

        this.productId = productId;
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;

        this.tradeCount = acc.tradeCount;
        this.baseVolume = acc.baseVolume;
        this.quoteVolume = acc.quoteVolume;

        this.minPrice = acc.minPrice;
        this.maxPrice = acc.maxPrice;

        this.priceRange = maxPrice.subtract(minPrice);

        this.vwap = quoteVolume.divide(
                baseVolume,
                18,
                RoundingMode.HALF_UP);
    }

    @Override
    public String toString() {
        return "MarketActivity{" +
                "productId='" + productId + '\'' +
                ", windowStart=" +
                Instant.ofEpochMilli(windowStart) +
                ", windowEnd=" +
                Instant.ofEpochMilli(windowEnd) +
                ", tradeCount=" + tradeCount +
                ", baseVolume=" + baseVolume.toPlainString() +
                ", quoteVolume=" + quoteVolume.toPlainString() +
                ", minPrice=" + minPrice.toPlainString() +
                ", maxPrice=" + maxPrice.toPlainString() +
                ", priceRange=" + priceRange.toPlainString() +
                ", vwap=" + vwap.toPlainString() +
                '}';
    }
}