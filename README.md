# Binance Trade Data Pipeline

Ingests Binance trades for **BTCUSDT** and **ETHUSDT** into **ClickHouse** as
trustworthy, deduplicated, gap-free, ordered data, and ships a live dashboard of
pipeline health. Built for the user story: *an analyst who wants fresh data they
can trust, and to hear about problems as soon as possible.*

> The full reasoning behind every decision is in **[DECISIONS.md](DECISIONS.md)**.
> Code comments explain the local "why"; that file explains the architectural "why".

## Quick start

```bash
docker compose up --build
```

Then open the dashboard:

- **Dashboard:** http://localhost:8501
- **ClickHouse (analyst ad-hoc SQL):** HTTP `http://localhost:8123`, native `localhost:9000`
  ```bash
  # example ad-hoc query
  docker exec -it binance_clickhouse clickhouse-client \
    --query "SELECT symbol, count(), max(event_time) FROM binance.trades GROUP BY symbol"
  ```

Within a few seconds you'll see trades flowing and the dashboard populating
(it's seeded with ~60s of lookback on first start so it isn't empty).

## Architecture

```
        Binance public REST  /api/v3/aggTrades   (no auth)
                    │   poll every 2s, walk the aggTradeId sequence with fromId
                    ▼
        ┌─────────────────────────────────────────────┐
        │  ingestor (one supervised Python loop)        │
        │                                               │
        │  fetch ──► trades_raw (BRONZE, append-only)   │
        │                    │                          │
        │            QUALITY GATE (per cycle):          │
        │             • dedup (by aggTradeId)           │
        │             • gap detect ──► backfill         │
        │             • validate (price/qty/ts/range)   │
        │             • promote contiguous prefix only  │
        │                    │                          │
        │                    ▼                          │
        │            trades (SILVER / FINAL, trusted)   │
        │                    │                          │
        │            data_quality_issues  (every issue) │
        └─────────────────────────────────────────────┘
                    │                         ▲
                    ▼                         │ SQL
              ClickHouse  ◄───────────────────┘
                    ▲
                    │ read-only
              dashboard (Streamlit, :8501)
```

The trust guarantee lives in one idea: **the final table is always a gap-free,
ordered, validated, deduped *prefix* of the Binance trade sequence.** A
**watermark** (the max promoted `aggTradeId`) only advances over a contiguous run
of validated trades, so gaps, duplicates, late and out-of-order data structurally
cannot enter it. See [DECISIONS.md §1 and §4](DECISIONS.md).

## What the dashboard shows (the brief's requirements)

- **How much data was ingested** — trusted vs raw (ingested) counts, in-flight.
- **Pipeline latency vs Binance** — min / avg / p95 / max lag, plus a lag-over-time chart.
- **Late-data statistics** — count and % of trades exceeding the 20-minute SLA.
- **Data-quality issues** — gaps, invalid rows, event-time inversions: counts and a live feed.
- Plus a **freshness** indicator (age of the newest trusted trade) and trade-volume chart.

## Project layout

```
docker-compose.yml          # one command brings up the whole stack
clickhouse/schema.sql        # the data model (applied idempotently by the ingestor)
ingestor/
  main.py                    # the supervised loop ("orchestration")
  pipeline.py                # fetch → quality gate → promote (the trust logic)
  binance.py                 # public REST client (retry/backoff, fromId walking)
  storage.py                 # all ClickHouse I/O; state is re-derived from the DB
  quality.py                 # normalisation + per-row validation
  config.py                  # env-tunable settings, each documented
dashboard/app.py             # Streamlit health dashboard
tests/
  test_pipeline_logic.py     # deterministic tests of the trust-critical logic
  live_smoke.py              # real end-to-end run against the live Binance API
```

## Configuration

Everything is env-tunable via Docker Compose environment variables and
[`config.py`](ingestor/config.py). Defaults work out of the box. Key ones:
`SYMBOLS`, `POLL_INTERVAL_SECONDS` (2s), `BOOTSTRAP_LOOKBACK_SECONDS` (60s),
`SLA_SECONDS` (1200 = 20 min), `BINANCE_BASE_URL`.

## Tests

```bash
# deterministic, no network/DB needed
python tests/test_pipeline_logic.py        # or: pytest tests/

# live end-to-end against the real Binance API (needs internet)
python tests/live_smoke.py
```

The logic tests cover dedup, gap detect + backfill, invalid-row blocking and
pagination. The live smoke test asserts the trusted output is contiguous,
ordered and deduped, and prints observed lag (≈2–4s steady state).

## Notable decisions at a glance

| Choice | Why (short) |
|---|---|
| REST `aggTrades` + `fromId` walk | Gap-free by construction, no auth, simplest path to trustworthy data |
| ClickHouse | Right OLAP for high-volume trades + analyst ad-hoc SQL; native dedup |
| Bronze → silver + watermark | Catch issues *before* the final table; final stays a clean prefix |
| Long-running loop, not Airflow | Streaming-ish workload; batch orchestrators are heavy infra we don't need |
| Streamlit dashboard | Simplest readable way to show the four required metrics |
| Stateless ingestor | Cursor + watermark re-derived from ClickHouse → crash-safe, no checkpoint store |

Full detail and trade-offs: **[DECISIONS.md](DECISIONS.md)**.
