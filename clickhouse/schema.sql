-- ClickHouse schema — single source of truth, applied idempotently by the
-- ingestor on startup. Design rationale: DECISIONS.md §4-5.

CREATE DATABASE IF NOT EXISTS binance;

-- BRONZE: append-only landing zone, may contain duplicates (retries,
-- backfills). ReplacingMergeTree collapses same (symbol, agg_trade_id) on
-- background merges, keeping the latest ingested_at.
CREATE TABLE IF NOT EXISTS binance.trades_raw
(
    symbol          LowCardinality(String),               -- added; the stream is per-symbol
    agg_trade_id    Int64,                                -- Binance "a" (monotonic per symbol)
    price           Decimal(38, 8),                       -- Binance "p"
    quantity        Decimal(38, 8),                       -- Binance "q"
    first_trade_id  Int64,                                -- Binance "f"
    last_trade_id   Int64,                                -- Binance "l"
    event_time      DateTime64(3, 'UTC'),                 -- Binance "T"
    is_buyer_maker  UInt8,                                -- Binance "m"
    is_best_match   UInt8,                                -- Binance "M"
    ingested_at     DateTime64(3, 'UTC') DEFAULT now64(3) -- when the poller stored the row
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (symbol, agg_trade_id);

-- SILVER / FINAL: the trusted table the analyst queries.
-- Invariant: per symbol, always a gap-free, ordered, validated, deduplicated
-- prefix of the Binance aggTrade sequence (enforced by the ingestor's
-- watermark promotion; engine-level dedup is only a safety net).
CREATE TABLE IF NOT EXISTS binance.trades
(
    symbol          LowCardinality(String),
    agg_trade_id    Int64,
    price           Decimal(38, 8),
    quantity        Decimal(38, 8),
    first_trade_id  Int64,
    last_trade_id   Int64,
    event_time      DateTime64(3, 'UTC'),
    is_buyer_maker  UInt8,
    is_best_match   UInt8,
    ingested_at     DateTime64(3, 'UTC'),
    promoted_at     DateTime64(3, 'UTC'),                 -- when the quality gate admitted the row (audit)
    lag_ms          Int64                                 -- end-to-end latency; both endpoints on Binance's clock
)
ENGINE = ReplacingMergeTree(promoted_at)
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (symbol, agg_trade_id);

-- OBSERVABILITY: one row per detected issue/gap event; the dashboard reads straight from here.
CREATE TABLE IF NOT EXISTS binance.data_quality_issues
(
    detected_at     DateTime64(3, 'UTC') DEFAULT now64(3),
    symbol          LowCardinality(String),
    issue_type      LowCardinality(String),   -- GAP / GAP_FILLED / INVALID_PRICE / ...
    severity        LowCardinality(String),   -- CRITICAL (blocked promotion) / WARNING (surfaced only)
    id_from         Int64,                    -- affected agg_trade_id range (inclusive)
    id_to           Int64,
    affected_count  Int64,
    detail          String
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(detected_at)
ORDER BY (detected_at, symbol);
