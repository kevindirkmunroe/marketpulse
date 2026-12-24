CREATE DATABASE IF NOT EXISTS marketpulse;

CREATE TABLE IF NOT EXISTS marketpulse.market_activity
(
    product_id LowCardinality(String),

    window_start DateTime64(3, 'UTC'),
    window_end DateTime64(3, 'UTC'),

    trade_count UInt64,

    base_volume Decimal(38, 18),
    quote_volume Decimal(38, 18),

    min_price Decimal(38, 18),
    max_price Decimal(38, 18),
    price_range Decimal(38, 18),

    vwap Decimal(38, 18)
)
ENGINE = MergeTree
ORDER BY (product_id, window_start);