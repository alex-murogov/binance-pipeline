"""Central configuration, all overridable via environment variables.
Reasoning behind the defaults: DECISIONS.md."""
from __future__ import annotations

import os


def _csv(name: str, default: str) -> list[str]:
    return [v.strip().upper() for v in os.getenv(name, default).split(",") if v.strip()]


# --- What to ingest --------------------------------------------------------
SYMBOLS: list[str] = _csv("SYMBOLS", "BTCUSDT,ETHUSDT")

# --- Binance API -----------------------------------------------------------
# Public market-data host: same endpoints as api.binance.com, no auth, and not
# geo-blocked (DECISIONS.md §2).
BINANCE_BASE_URL: str = os.getenv("BINANCE_BASE_URL", "https://data-api.binance.vision")

# /aggTrades caps the page size at 1000.
PAGE_LIMIT: int = int(os.getenv("PAGE_LIMIT", "1000"))

# Bounds one symbol's work per cycle; a backlog drains over the next cycles.
MAX_PAGES_PER_CYCLE: int = int(os.getenv("MAX_PAGES_PER_CYCLE", "20"))

# --- Cadence ---------------------------------------------------------------
# 2s -> single-digit-second freshness, far inside the 20-minute SLA.
POLL_INTERVAL_SECONDS: float = float(os.getenv("POLL_INTERVAL_SECONDS", "2"))

# --- Bootstrap -------------------------------------------------------------
# Cold start anchors at "roughly now" instead of backfilling history;
# 0 = start strictly from the latest trade.
BOOTSTRAP_LOOKBACK_SECONDS: int = int(os.getenv("BOOTSTRAP_LOOKBACK_SECONDS", "60"))

# --- Promotion / quality ---------------------------------------------------
# Max rows considered for promotion (raw -> final) per symbol per cycle.
PROMOTE_BATCH_CAP: int = int(os.getenv("PROMOTE_BATCH_CAP", "20000"))

# The brief's SLA; trades promoted later than this count as "late".
SLA_SECONDS: int = int(os.getenv("SLA_SECONDS", "1200"))  # 20 minutes

# Tolerance when sanity-checking event timestamps against Binance's clock.
CLOCK_SKEW_SECONDS: int = int(os.getenv("CLOCK_SKEW_SECONDS", "5"))

# Backfill attempts per gap before promoting past it (DECISIONS.md §7).
BACKFILL_MAX_ATTEMPTS: int = int(os.getenv("BACKFILL_MAX_ATTEMPTS", "3"))

# --- ClickHouse ------------------------------------------------------------
CLICKHOUSE_HOST: str = os.getenv("CLICKHOUSE_HOST", "clickhouse")
CLICKHOUSE_PORT: int = int(os.getenv("CLICKHOUSE_PORT", "8123"))
CLICKHOUSE_USER: str = os.getenv("CLICKHOUSE_USER", "default")
CLICKHOUSE_PASSWORD: str = os.getenv("CLICKHOUSE_PASSWORD", "")

# Schema DDL applied on startup (mounted in compose).
SCHEMA_PATH: str = os.getenv("SCHEMA_PATH", "/app/schema.sql")
