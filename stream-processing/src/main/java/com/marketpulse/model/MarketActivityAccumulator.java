package com.marketpulse.model;

import java.io.Serializable;
import java.math.BigDecimal;

public class MarketActivityAccumulator implements Serializable {

    public long tradeCount = 0L;

    public BigDecimal baseVolume = BigDecimal.ZERO;

    public BigDecimal quoteVolume = BigDecimal.ZERO;

    public BigDecimal minPrice;

    public BigDecimal maxPrice;

    public MarketActivityAccumulator() {
    }
}