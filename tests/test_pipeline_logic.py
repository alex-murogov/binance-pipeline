"""Deterministic tests for the trust-critical promotion logic.

These exercise the heart of the pipeline — dedup, gap detection + backfill,
ordering, row validation and the watermark — without needing ClickHouse or the
network. Fakes stand in for storage and Binance so the behaviour is fully
controlled and repeatable.

Run with:  python tests/test_pipeline_logic.py   (or `pytest tests/`)
"""
from __future__ import annotations

import os
import sys
from datetime import datetime, timezone
from decimal import Decimal
from typing import Optional

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "ingestor"))

import config  # noqa: E402
import quality  # noqa: E402
from pipeline import SymbolPipeline  # noqa: E402

SYMBOL = "BTCUSDT"
BASE_T = 1_700_000_000_000  # event-time base (ms)
SERVER_T = BASE_T + 10_000_000  # well ahead, so nothing trips FUTURE_TIMESTAMP


# --- Fakes -----------------------------------------------------------------
class FakeBinance:
    """In-memory 'exchange' with contiguous aggTrades, mimicking fromId walking."""

    def __init__(self, ids: list[int]) -> None:
        self.exchange = {i: self._mk(i) for i in ids}

    @staticmethod
    def _mk(i: int) -> dict:
        return {"a": i, "p": "100.00", "q": "1.0", "f": i * 10, "l": i * 10 + 1,
                "T": BASE_T + i, "m": True, "M": True}

    def server_time(self) -> int:
        return SERVER_T

    def latest_agg_id(self, symbol: str) -> int:
        return max(self.exchange)

    def first_id_at_or_after(self, symbol: str, start_time_ms: int) -> Optional[int]:
        ids = sorted(i for i, t in self.exchange.items() if t["T"] >= start_time_ms)
        return ids[0] if ids else None

    def agg_trades(self, symbol, *, from_id=None, start_time_ms=None,
                   end_time_ms=None, limit=1000):
        ids = sorted(self.exchange)
        if from_id is not None:
            ids = [i for i in ids if i >= from_id]
        if start_time_ms is not None:
            ids = [i for i in ids if self.exchange[i]["T"] >= start_time_ms]
        if end_time_ms is not None:
            ids = [i for i in ids if self.exchange[i]["T"] <= end_time_ms]
        return [self.exchange[i] for i in ids[:limit]]


class FakeStorage:
    """Replicates the ClickHouse Storage contract in memory, including the
    'one row per id, ordered, beyond the watermark' semantics of fetch_promotable
    and the duplicate-tolerant nature of bronze."""

    def __init__(self) -> None:
        self.raw: list[dict] = []     # bronze (may contain duplicates)
        self.final: list[dict] = []   # silver (trusted)
        self.issues: list[dict] = []

    # cursors
    def max_raw_id(self, symbol):
        ids = [r["agg_trade_id"] for r in self.raw]
        return max(ids) if ids else None

    def min_raw_id(self, symbol):
        ids = [r["agg_trade_id"] for r in self.raw]
        return min(ids) if ids else None

    def watermark(self, symbol):
        ids = [r["agg_trade_id"] for r in self.final]
        return max(ids) if ids else None

    # reads
    def fetch_promotable(self, symbol, after_id, limit):
        seen, out = set(), []
        for r in sorted(self.raw, key=lambda r: r["agg_trade_id"]):
            rid = r["agg_trade_id"]
            if rid <= after_id or rid in seen:
                continue
            seen.add(rid)
            out.append(dict(r))
            if len(out) >= limit:
                break
        return out

    # writes
    def insert_raw(self, symbol, trades):
        for t in trades:
            self.raw.append({
                "agg_trade_id": t["agg_trade_id"], "price": t["price"],
                "quantity": t["quantity"], "first_trade_id": t["first_trade_id"],
                "last_trade_id": t["last_trade_id"],
                "event_time": quality.event_time_dt(t),
                "is_buyer_maker": t["is_buyer_maker"],
                "is_best_match": t["is_best_match"],
                "ingested_at": datetime.now(tz=timezone.utc),
            })

    def insert_final(self, symbol, rows):
        existing = {r["agg_trade_id"] for r in self.final}
        inserted = 0
        for r in rows:
            if r["agg_trade_id"] in existing:
                continue
            self.final.append({**r, "symbol": symbol})
            existing.add(r["agg_trade_id"])
            inserted += 1
        return inserted

    def log_issue(self, symbol, issue_type, severity, id_from, id_to,
                  affected_count, detail):
        self.issues.append({"type": issue_type, "severity": severity,
                            "id_from": id_from, "id_to": id_to,
                            "n": affected_count, "detail": detail})

    # helper for tests: directly seed a bronze row by id
    def seed_raw(self, agg_id, price="100.00"):
        self.raw.append({
            "agg_trade_id": agg_id, "price": Decimal(price), "quantity": Decimal("1.0"),
            "first_trade_id": agg_id * 10, "last_trade_id": agg_id * 10 + 1,
            "event_time": datetime.fromtimestamp((BASE_T + agg_id) / 1000, tz=timezone.utc),
            "is_buyer_maker": 1, "is_best_match": 1,
            "ingested_at": datetime.now(tz=timezone.utc),
        })


def _ids(rows):
    return [r["agg_trade_id"] for r in rows]


# --- Tests -----------------------------------------------------------------
def test_dedup_contiguous_and_gap_backfill():
    """Bronze has a duplicate and a hole at 106. Promotion must dedup, stop at
    the hole, backfill it, then continue — final stays a contiguous prefix."""
    storage = FakeStorage()
    binance = FakeBinance(ids=list(range(100, 109)))  # exchange holds 100..108
    # Bronze: 100..105 (with a dup of 102), hole at 106, then 107,108.
    for i in [100, 101, 102, 102, 103, 104, 105, 107, 108]:
        storage.seed_raw(i)

    p = SymbolPipeline(SYMBOL, binance, storage)
    p._promote(SERVER_T)
    assert _ids(storage.final) == [100, 101, 102, 103, 104, 105], _ids(storage.final)
    assert any(i["type"] == "GAP_FILLED" for i in storage.issues), storage.issues

    # Next cycle: 106 was backfilled into bronze, so the prefix extends.
    p._promote(SERVER_T)
    assert _ids(storage.final) == list(range(100, 109)), _ids(storage.final)
    # Final is strictly increasing (ordered) and unique (deduped).
    assert _ids(storage.final) == sorted(set(_ids(storage.final)))
    assert not any(i["severity"] == "CRITICAL" for i in storage.issues)
    print("OK test_dedup_contiguous_and_gap_backfill")


def test_invalid_row_blocks_promotion():
    """A bad price must block promotion at that id (fail-safe), not slip through
    and not silently drop, leaving a CRITICAL issue for an operator."""
    storage = FakeStorage()
    binance = FakeBinance(ids=list(range(200, 205)))
    storage.seed_raw(200)
    storage.seed_raw(201, price="0")   # invalid: price <= 0
    storage.seed_raw(202)

    p = SymbolPipeline(SYMBOL, binance, storage)
    p._promote(SERVER_T)

    assert _ids(storage.final) == [200], _ids(storage.final)  # held at the bad row
    crit = [i for i in storage.issues if i["severity"] == "CRITICAL"]
    assert crit and crit[0]["type"] == "INVALID_PRICE", storage.issues
    print("OK test_invalid_row_blocks_promotion")


def test_ingest_walks_all_pages():
    """_ingest must page through the whole backlog (within the cap) using the
    fromId cursor, landing every trade in bronze exactly once per logical id."""
    config.PAGE_LIMIT = 100
    config.MAX_PAGES_PER_CYCLE = 50
    # Large lookback so the synthetic (far-past) event times fall inside the
    # bootstrap window and we anchor at the first id rather than the latest.
    config.BOOTSTRAP_LOOKBACK_SECONDS = 20_000
    storage = FakeStorage()
    binance = FakeBinance(ids=list(range(1000, 1000 + 350)))  # 350 trades, 4 pages

    p = SymbolPipeline(SYMBOL, binance, storage)
    p._ingest()

    got = sorted({r["agg_trade_id"] for r in storage.raw})
    assert got == list(range(1000, 1350)), (got[:3], got[-3:], len(got))
    print("OK test_ingest_walks_all_pages")


def test_final_insert_is_idempotent_with_stale_watermark():
    """If the previous final insert succeeded but the client failed before the
    in-memory watermark moved, retrying promotion must not duplicate rows."""
    storage = FakeStorage()
    binance = FakeBinance(ids=list(range(300, 303)))
    for i in range(300, 303):
        storage.seed_raw(i)
    p = SymbolPipeline(SYMBOL, binance, storage)

    p._promote(SERVER_T)
    assert _ids(storage.final) == [300, 301, 302], _ids(storage.final)

    # Simulate a retry path: ClickHouse has the rows, but this process still
    # believes the old watermark is active because the prior insert response was
    # lost before the cache update.
    p._watermark = 299
    p._promote(SERVER_T)

    assert _ids(storage.final) == [300, 301, 302], _ids(storage.final)
    assert p._watermark == 302
    print("OK test_final_insert_is_idempotent_with_stale_watermark")


if __name__ == "__main__":
    test_dedup_contiguous_and_gap_backfill()
    test_invalid_row_blocks_promotion()
    test_ingest_walks_all_pages()
    test_final_insert_is_idempotent_with_stale_watermark()
    print("\nAll pipeline-logic tests passed.")
