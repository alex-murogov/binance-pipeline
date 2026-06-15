"""Normalisation + row-level quality checks. Sequence-level checks (gaps,
ordering) live in pipeline.py. Why these checks: DECISIONS.md §6."""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Optional


def normalize(symbol: str, raw: dict[str, Any]) -> dict[str, Any]:
    """Raw Binance aggTrade dict -> typed row. Decimal (not float) for
    price/quantity: financial values, no rounding."""
    return {
        "symbol": symbol,
        "agg_trade_id": int(raw["a"]),
        "price": Decimal(raw["p"]),
        "quantity": Decimal(raw["q"]),
        "first_trade_id": int(raw["f"]),
        "last_trade_id": int(raw["l"]),
        "event_time_ms": int(raw["T"]),
        "is_buyer_maker": 1 if raw["m"] else 0,
        "is_best_match": 1 if raw["M"] else 0,
    }


def event_time_dt(trade: dict[str, Any]) -> datetime:
    """Binance event time (ms epoch) -> tz-aware UTC datetime."""
    return datetime.fromtimestamp(trade["event_time_ms"] / 1000, tz=timezone.utc)


def validate(trade: dict[str, Any], server_time_ms: int,
             clock_skew_seconds: int) -> Optional[tuple[str, str]]:
    """Return (issue_type, detail) if the trade is invalid, else None.
    Non-None is CRITICAL: it blocks promotion at this id."""
    if trade["price"] <= 0:
        return ("INVALID_PRICE", f"price={trade['price']}")
    if trade["quantity"] <= 0:
        return ("INVALID_QTY", f"quantity={trade['quantity']}")
    if trade["last_trade_id"] < trade["first_trade_id"]:
        return ("BAD_TRADE_ID_RANGE",
                f"first={trade['first_trade_id']} last={trade['last_trade_id']}")
    if trade["event_time_ms"] > server_time_ms + clock_skew_seconds * 1000:
        return ("FUTURE_TIMESTAMP",
                f"event_time_ms={trade['event_time_ms']} server_time_ms={server_time_ms}")
    return None
