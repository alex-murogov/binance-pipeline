"""Ingestor entrypoint: one supervised fixed-cadence loop, restarted by Docker
on failure. Crash-safe because state is re-derived from ClickHouse. Why not a
batch orchestrator: DECISIONS.md §8."""
from __future__ import annotations

import logging
import time

import config
from binance import BinanceClient
from pipeline import SymbolPipeline
from storage import Storage

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
log = logging.getLogger("main")


def main():
    log.info("starting ingestor for symbols=%s interval=%ss base_url=%s",
             config.SYMBOLS, config.POLL_INTERVAL_SECONDS, config.BINANCE_BASE_URL)

    storage = Storage()
    storage.apply_schema()
    client = BinanceClient()
    pipelines = [SymbolPipeline(sym, client, storage) for sym in config.SYMBOLS]

    while True:
        started = time.monotonic()
        for p in pipelines:
            try:
                p.run_cycle()
            except Exception as e:  # noqa: BLE001 - one bad cycle must not kill the loop
                log.exception("cycle failed for %s; continuing", p.symbol)
        # Sleep only the remainder of the interval so cycles don't drift.
        elapsed = time.monotonic() - started
        time.sleep(max(0.0, config.POLL_INTERVAL_SECONDS - elapsed))


if __name__ == "__main__":
    main()
