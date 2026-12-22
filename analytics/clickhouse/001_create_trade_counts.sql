CREATE DATABASE IF NOT EXISTS marketpulse;

CREATE TABLE IF NOT EXISTS marketpulse.trade_counts
(
    product_id LowCardinality(String),
    window_start DateTime64(3, 'UTC'),
    window_end DateTime64(3, 'UTC'),
    trade_count UInt64
)
ENGINE = MergeTree
ORDER BY (product_id, window_start);
