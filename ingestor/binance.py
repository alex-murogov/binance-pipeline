"""Thin client over the Binance public REST market-data API, with
retry/backoff for transient errors and rate limits."""
from __future__ import annotations

import logging
import time
from typing import Any, Optional

import requests

import config

log = logging.getLogger("binance")


class BinanceClient:
    # 429 = rate limited, 418 = banned for ignoring 429s; honour Retry-After.
    _RATE_LIMIT_STATUS = {429, 418}

    def __init__(self, base_url: str = config.BINANCE_BASE_URL,
                 session: Optional[requests.Session] = None) -> None:
        self.base_url = base_url.rstrip("/")
        self.session = session or requests.Session()

    def _get(self, path: str, params: dict[str, Any], *, max_retries: int = 5) -> Any:
        url = f"{self.base_url}{path}"
        delay = 0.5
        for attempt in range(1, max_retries + 1):
            try:
                resp = self.session.get(url, params=params, timeout=15)
                if resp.status_code in self._RATE_LIMIT_STATUS:
                    # Respect Binance's own backoff hint; fall back to exponential.
                    wait = float(resp.headers.get("Retry-After", delay))
                    log.warning("rate limited (%s) on %s, sleeping %.1fs",
                                resp.status_code, path, wait)
                    time.sleep(wait)
                    delay = min(delay * 2, 30)
                    continue
                resp.raise_for_status()
                return resp.json()
            except (requests.RequestException, ValueError) as exc:
                if attempt == max_retries:
                    raise
                log.warning("request to %s failed (%s), retry %d/%d in %.1fs",
                            path, exc, attempt, max_retries, delay)
                time.sleep(delay)
                delay = min(delay * 2, 30)
        raise RuntimeError("unreachable")

    # --- endpoints ---------------------------------------------------------
    def server_time(self) -> int:
        """Binance server time in ms. Used to sanity-check event timestamps."""
        return int(self._get("/api/v3/time", {})["serverTime"])

    def agg_trades(self, symbol: str, *, from_id: Optional[int] = None,
                   start_time_ms: Optional[int] = None, end_time_ms: Optional[int] = None,
                   limit: int = config.PAGE_LIMIT) -> list[dict[str, Any]]:
        """Aggregate trades. `from_id` is inclusive and runs forward — this is
        what lets us walk the id sequence with no gaps."""
        params: dict[str, Any] = {"symbol": symbol, "limit": limit}
        if from_id is not None:
            params["fromId"] = from_id
        if start_time_ms is not None:
            params["startTime"] = start_time_ms
        if end_time_ms is not None:
            params["endTime"] = end_time_ms
        return self._get("/api/v3/aggTrades", params)

    def latest_agg_id(self, symbol: str) -> int:
        """aggTradeId of the most recent trade (limit=1, no fromId)."""
        trades = self.agg_trades(symbol, limit=1)
        if not trades:
            raise RuntimeError(f"no trades returned for {symbol}")
        return int(trades[-1]["a"])

    def first_id_at_or_after(self, symbol: str, start_time_ms: int) -> Optional[int]:
        """aggTradeId of the first trade at/after a timestamp (1s window), for
        bootstrap."""
        trades = self.agg_trades(symbol, start_time_ms=start_time_ms,
                                 end_time_ms=start_time_ms + 1000)
        return int(trades[0]["a"]) if trades else None
