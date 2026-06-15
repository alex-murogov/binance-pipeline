"""Per-symbol pipeline: fetch -> land in bronze -> quality-gate -> promote.

Design rationale: DECISIONS.md; the trust invariant is documented on
binance.trades in clickhouse/schema.sql.
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Optional

import config
import quality
from binance import BinanceClient
from storage import Storage

log = logging.getLogger("pipeline")


def _dt_to_ms(dt: datetime) -> int:
    """ClickHouse datetime -> epoch ms; naive values are treated as UTC."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


class SymbolPipeline:
    def __init__(self, symbol: str, client: BinanceClient, storage: Storage) -> None:
        self.symbol = symbol
        self.client = client
        self.storage = storage
        # gap_from -> attempts; cleared once a gap fills.
        self._gap_attempts: dict[int, int] = {}
        # Last promoted event_time, for out-of-order detection (observability).
        self._last_event_ms: Optional[int] = None
        # Watermark cache: derived from ClickHouse once per process lifetime,
        # then maintained in memory (this process is the only writer).
        self._watermark: Optional[int] = None

    # === public entrypoint =================================================
    def run_cycle(self) -> None:
        self._ingest()
        # Sampled after ingest so lag = server_time - event_time is measured
        # on Binance's clock only and can never go negative (DECISIONS.md §5).
        server_time_ms = self.client.server_time()
        self._promote(server_time_ms)

    # === step 1: fetch into bronze =========================================
    def _ingest(self) -> None:
        last_raw = self.storage.max_raw_id(self.symbol)
        from_id = (last_raw + 1) if last_raw is not None else self._bootstrap_from_id()

        pages = 0
        while pages < config.MAX_PAGES_PER_CYCLE:
            batch = self.client.agg_trades(self.symbol, from_id=from_id,
                                           limit=config.PAGE_LIMIT)
            if not batch:
                break
            trades = [quality.normalize(self.symbol, t) for t in batch]
            self.storage.insert_raw(self.symbol, trades)
            from_id = trades[-1]["agg_trade_id"] + 1
            pages += 1
            if len(batch) < config.PAGE_LIMIT:
                break  # reached the live tip
        if pages == config.MAX_PAGES_PER_CYCLE:
            log.info("%s: hit page cap (%d); will continue draining next cycle",
                     self.symbol, pages)

    def _bootstrap_from_id(self) -> int:
        """Cold-start anchor for the trusted stream (see config docstring)."""
        if config.BOOTSTRAP_LOOKBACK_SECONDS <= 0:
            anchor = self.client.latest_agg_id(self.symbol)
        else:
            start = self.client.server_time() - config.BOOTSTRAP_LOOKBACK_SECONDS * 1000
            anchor = self.client.first_id_at_or_after(self.symbol, start) \
                or self.client.latest_agg_id(self.symbol)
        log.info("%s: bootstrapping trusted stream from aggTradeId=%d",
                 self.symbol, anchor)
        return anchor

    # === step 2: quality gate + promotion ==================================
    def _promote(self, server_time_ms: int) -> None:
        watermark = self._current_watermark()
        if watermark is None:
            return  # nothing ingested yet

        rows = self.storage.fetch_promotable(
            self.symbol, watermark, config.PROMOTE_BATCH_CAP)
        if not rows:
            return

        to_promote: list[dict] = []
        expected = watermark + 1
        i = 0
        while i < len(rows):
            row = rows[i]
            rid = row["agg_trade_id"]

            if rid < expected:           # duplicate of an already-promoted id
                i += 1
                continue

            if rid > expected:           # gap: [expected .. rid-1] missing
                if self._resolve_gap(expected, server_time_ms):
                    break                # hold the watermark; retry next cycle
                # Unrecoverable: log loudly and promote past the hole
                # (liveness over a permanent halt, DECISIONS.md §7).
                self.storage.log_issue(
                    self.symbol, "GAP", "CRITICAL", expected, rid - 1,
                    rid - expected,
                    "unrecoverable gap; promoted past it to preserve liveness")
                expected = rid
                continue                 # re-evaluate this row, now in order

            # rid == expected: validate before it may enter the trusted table.
            event_ms = _dt_to_ms(row["event_time"])
            issue = quality.validate(
                {"price": row["price"], "quantity": row["quantity"],
                 "first_trade_id": row["first_trade_id"],
                 "last_trade_id": row["last_trade_id"], "event_time_ms": event_ms},
                server_time_ms, config.CLOCK_SKEW_SECONDS)
            if issue:
                issue_type, detail = issue
                # Fail-safe: a failing row blocks promotion at this id.
                self.storage.log_issue(self.symbol, issue_type, "CRITICAL",
                                       rid, rid, 1, detail)
                break

            row["lag_ms"] = max(0, server_time_ms - event_ms)  # Binance-clock lag
            self._check_event_order(event_ms, rid)
            to_promote.append(row)
            expected += 1
            i += 1

        if to_promote:
            inserted = self.storage.insert_final(self.symbol, to_promote)
            self._watermark = to_promote[-1]["agg_trade_id"]
            log.info("%s: advanced watermark over %d trades (%d inserted), watermark -> %d",
                     self.symbol, len(to_promote), inserted, self._watermark)

    def _current_watermark(self) -> Optional[int]:
        """Max promoted id; on a fresh start falls back to min(bronze)-1.
        Queried once, then served from the in-memory cache."""
        if self._watermark is not None:
            return self._watermark
        wm = self.storage.watermark(self.symbol)
        if wm is None:
            min_raw = self.storage.min_raw_id(self.symbol)
            wm = (min_raw - 1) if min_raw is not None else None
        self._watermark = wm
        return wm

    # === gap handling ======================================================
    def _resolve_gap(self, gap_from: int, server_time_ms: int) -> bool:
        """Try to backfill a missing id. True = hold the watermark and retry
        next cycle; False = give up (caller promotes past the gap)."""
        attempts = self._gap_attempts.get(gap_from, 0) + 1
        self._gap_attempts[gap_from] = attempts

        batch = self.client.agg_trades(self.symbol, from_id=gap_from,
                                       limit=config.PAGE_LIMIT)
        if batch:
            self.storage.insert_raw(
                self.symbol, [quality.normalize(self.symbol, t) for t in batch])
            if int(batch[0]["a"]) == gap_from:
                self._gap_attempts.pop(gap_from, None)
                self.storage.log_issue(
                    self.symbol, "GAP_FILLED", "WARNING", gap_from, gap_from, 1,
                    f"missing id backfilled on attempt {attempts}")
                return True

        if attempts >= config.BACKFILL_MAX_ATTEMPTS:
            self._gap_attempts.pop(gap_from, None)
            return False
        log.warning("%s: gap at id=%d not yet fillable (attempt %d/%d)",
                    self.symbol, gap_from, attempts, config.BACKFILL_MAX_ATTEMPTS)
        return True

    # === observability-only check ==========================================
    def _check_event_order(self, event_ms: int, rid: int) -> None:
        """Binance event_time can move backwards relative to aggTradeId; the
        final table is ordered by id, so this is surfaced as WARNING only."""
        if self._last_event_ms is not None and event_ms < self._last_event_ms:
            self.storage.log_issue(
                self.symbol, "OUT_OF_ORDER_EVENT_TIME", "WARNING", rid, rid, 1,
                f"event_time went backwards by {self._last_event_ms - event_ms} ms")
        self._last_event_ms = event_ms
