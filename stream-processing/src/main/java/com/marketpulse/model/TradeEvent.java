package com.marketpulse.model;

import java.io.Serializable;
import java.math.BigDecimal;

public class TradeEvent implements Serializable {

    public String productId;
    public long tradeId;
    public BigDecimal price;
    public BigDecimal size;
    public String side;
    public String eventTime;
    public String ingestedAt;

    public TradeEvent() {
    }

    public TradeEvent(
            String productId,
            long tradeId,
            BigDecimal price,
            BigDecimal size,
            String side,
            String eventTime,
            String ingestedAt) {

        this.productId = productId;
        this.tradeId = tradeId;
        this.price = price;
        this.size = size;
        this.side = side;
        this.eventTime = eventTime;
        this.ingestedAt = ingestedAt;
    }

    @Override
    public String toString() {
        return "TradeEvent{" +
                "productId='" + productId + '\'' +
                ", tradeId=" + tradeId +
                ", price=" + price +
                ", size=" + size +
                ", side='" + side + '\'' +
                ", eventTime='" + eventTime + '\'' +
                ", ingestedAt='" + ingestedAt + '\'' +
                '}';
    }
}