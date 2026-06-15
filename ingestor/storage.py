"""All ClickHouse I/O. The process keeps no durable state of its own: cursors
and the watermark are derived from the tables, so restarts are safe."""
from __future__ import annotations

import logging
import time
from datetime import datetime, timezone
from typing import Any, Optional

import clickhouse_connect
from clickhouse_connect.driver.client import Client

import config
import quality

log = logging.getLogger("storage")

# Column order used for inserts. Must match the SELECTs and the schema.
_RAW_COLS = ["symbol", "agg_trade_id", "price", "quantity", "first_trade_id",
             "last_trade_id", "event_time", "is_buyer_maker", "is_best_match",
             "ingested_at"]
_FINAL_COLS = _RAW_COLS + ["promoted_at", "lag_ms"]


def _now() -> datetime:
    return datetime.now(tz=timezone.utc)


class Storage:
    def __init__(self) -> None:
        self.client: Client = self._connect_with_retry()

    # --- lifecycle ---------------------------------------------------------
    def _connect_with_retry(self, attempts: int = 30, delay: float = 2.0) -> Client:
        """Wait for ClickHouse to accept connections (it may still be booting
        even after the compose health check flips green)."""
        last: Optional[Exception] = None
        for i in range(1, attempts + 1):
            try:
                client = clickhouse_connect.get_client(
                    host=config.CLICKHOUSE_HOST, port=config.CLICKHOUSE_PORT,
                    username=config.CLICKHOUSE_USER, password=config.CLICKHOUSE_PASSWORD,
                )
                client.command("SELECT 1")
                log.info("connected to ClickHouse at %s:%s",
                         config.CLICKHOUSE_HOST, config.CLICKHOUSE_PORT)
                return client
            except Exception as exc:  #  retry on anything
                last = exc
                log.info("waiting for ClickHouse (%d/%d): %s", i, attempts, exc)
                time.sleep(delay)
        raise RuntimeError(f"could not connect to ClickHouse: {last}")

    def apply_schema(self) -> None:
        """Create database + tables idempotently. """
        with open(config.SCHEMA_PATH, encoding="utf-8") as fh:
            ddl = fh.read()
        for stmt in _split_sql(ddl):
            if _has_sql(stmt):
                self.client.command(stmt)
        log.info("schema applied from %s", config.SCHEMA_PATH)

    # --- cursors / watermark (derived from the data) -----------------------
    # `ORDER BY ... LIMIT 1` instead of max()/min(): it matches the sort key,
    # so ClickHouse reads only the edge of each part — O(parts), not O(rows).
    def _get_trade_id_from_query(self, sql: str, symbol: str) -> Optional[int]:
        rows = self.client.query(sql, parameters={"s": symbol}).result_rows
        val = rows[0][0] if rows else None
        # `is not None`, not a truthiness test: agg_trade_id 0 is a valid id and
        # must not be misread as "no data". Only an empty result means no rows.
        return int(val) if val is not None else None


    def max_raw_id(self, symbol: str) -> Optional[int]:
        """Highest aggTradeId in bronze -> next fetch starts +1."""
        return self._get_trade_id_from_query(
            "SELECT agg_trade_id FROM binance.trades_raw WHERE symbol=%(s)s "
            "ORDER BY agg_trade_id DESC LIMIT 1",
            symbol)

    def min_raw_id(self, symbol: str) -> Optional[int]:
        return self._get_trade_id_from_query(
            "SELECT agg_trade_id FROM binance.trades_raw WHERE symbol=%(s)s "
            "ORDER BY agg_trade_id ASC LIMIT 1",
            symbol)

    def watermark(self, symbol: str) -> Optional[int]:
        """Max promoted id (the final table is a gap-free prefix, so its max
        is the high-water mark of trusted data)."""
        return self._get_trade_id_from_query(
            "SELECT agg_trade_id FROM binance.trades WHERE symbol=%(s)s "
            "ORDER BY agg_trade_id DESC LIMIT 1",
            symbol)


    # --- reads for promotion ----------------------------------------------
    def fetch_promotable(self, symbol: str, after_id: int, limit: int) -> list[dict[str, Any]]:
        """Bronze rows beyond the watermark, ordered, one per id (LIMIT 1 BY)."""
        sql = """
            SELECT agg_trade_id, price, quantity, first_trade_id, last_trade_id,
                   event_time, is_buyer_maker, is_best_match, ingested_at
            FROM binance.trades_raw
            WHERE symbol = %(s)s
                AND agg_trade_id > %(after)s
            ORDER BY agg_trade_id
            LIMIT 1 BY agg_trade_id
            LIMIT %(lim)s
        """
        res = self.client.query(
            sql, parameters={"s": symbol, "after": after_id, "lim": limit})
        cols = res.column_names
        return [dict(zip(cols, row)) for row in res.result_rows]

    # --- writes ------------------------------------------------------------
    def insert_raw(self, symbol: str, trades: list[dict[str, Any]]) -> None:
        if not trades:
            return
        now = _now()
        data = [[
            symbol, t["agg_trade_id"], t["price"], t["quantity"],
            t["first_trade_id"], t["last_trade_id"], quality.event_time_dt(t),
            t["is_buyer_maker"], t["is_best_match"], now,
        ] for t in trades]
        self.client.insert("binance.trades_raw", data, column_names=_RAW_COLS)

    def insert_final(self, symbol: str, rows: list[dict[str, Any]]) -> int:
        """Promote validated rows idempotently.
        """
        if not rows:
            return 0
        existing = self._existing_final_ids(
            symbol,
            min(r["agg_trade_id"] for r in rows),
            max(r["agg_trade_id"] for r in rows),
        )
        pending = [r for r in rows if r["agg_trade_id"] not in existing]
        if not pending:
            log.info("%s: final insert skipped %d already-promoted rows",
                     symbol, len(rows))
            return 0
        now = _now()
        data = [[
            symbol, r["agg_trade_id"], r["price"], r["quantity"],
            r["first_trade_id"], r["last_trade_id"], r["event_time"],
            r["is_buyer_maker"], r["is_best_match"], r["ingested_at"], now,
            r["lag_ms"],
        ] for r in pending]
        self.client.insert("binance.trades", data, column_names=_FINAL_COLS)
        if len(pending) < len(rows):
            log.info("%s: final insert skipped %d already-promoted rows",
                     symbol, len(rows) - len(pending))
        return len(pending)

    def _existing_final_ids(self, symbol: str, id_from: int, id_to: int) -> set[int]:
        sql = """
            SELECT agg_trade_id
            FROM binance.trades
            WHERE symbol = %(s)s
                AND agg_trade_id BETWEEN %(lo)s AND %(hi)s
        """
        rows = self.client.query(
            sql, parameters={"s": symbol, "lo": id_from, "hi": id_to}
        ).result_rows
        return {int(row[0]) for row in rows}

    def log_issue(self, symbol: str, issue_type: str, severity: str,
                  id_from: int, id_to: int, affected_count: int, detail: str) -> None:
        self.client.insert(
            "binance.data_quality_issues",
            [[_now(), symbol, issue_type, severity, id_from, id_to,
              affected_count, detail]],
            column_names=["detected_at", "symbol", "issue_type", "severity",
                          "id_from", "id_to", "affected_count", "detail"])
        level = logging.ERROR if severity == "CRITICAL" else logging.WARNING
        log.log(level, "[DQ %s] %s %s ids=[%d..%d] n=%d: %s",
                severity, symbol, issue_type, id_from, id_to, affected_count, detail)


def _split_sql(text: str) -> list[str]:
    """Split a DDL script on ';', stripping -- comments first so a ';' inside
    a comment can't terminate a statement."""
    no_comments = "\n".join(line.split("--", 1)[0] for line in text.splitlines())
    return [s for s in no_comments.split(";")]


def _has_sql(stmt: str) -> bool:
    return bool(stmt.strip())
