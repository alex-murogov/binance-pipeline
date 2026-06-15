"""Live end-to-end smoke test (requires network, hits the real Binance API).

Runs the REAL Binance client + normalization + quality gate + promotion against
an in-memory store for a few cycles, then asserts the trusted output is a
contiguous, ordered, deduplicated prefix and reports the observed pipeline lag.
Not part of the unit suite (it needs the internet); run it manually:

    python tests/live_smoke.py
"""
from __future__ import annotations

import os
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "ingestor"))

from binance import BinanceClient            # noqa: E402  (real client)
from pipeline import SymbolPipeline          # noqa: E402
from test_pipeline_logic import FakeStorage  # noqa: E402  (reuse the in-memory store)

SYMBOL = os.getenv("SMOKE_SYMBOL", "BTCUSDT")
CYCLES = int(os.getenv("SMOKE_CYCLES", "5"))


def main() -> None:
    storage = FakeStorage()
    pipe = SymbolPipeline(SYMBOL, BinanceClient(), storage)

    for n in range(1, CYCLES + 1):
        pipe.run_cycle()
        ids = sorted({r["agg_trade_id"] for r in storage.final})
        print(f"cycle {n}: raw={len(storage.raw)} trusted={len(ids)} "
              f"watermark={ids[-1] if ids else None}")
        time.sleep(2)

    ids = sorted(r["agg_trade_id"] for r in storage.final)
    assert ids, "no trusted trades were promoted"
    assert ids == list(range(ids[0], ids[0] + len(ids))), "final table has a gap!"
    assert len(ids) == len(set(ids)), "final table has duplicates!"

    now = datetime.now(tz=timezone.utc)
    lags = [(now - r["event_time"]).total_seconds() for r in storage.final]
    print(f"\nTrusted trades: {len(ids)}  ids[{ids[0]}..{ids[-1]}] (contiguous, deduped)")
    print(f"Observed lag vs Binance event time: "
          f"min={min(lags):.2f}s avg={sum(lags)/len(lags):.2f}s max={max(lags):.2f}s")
    print(f"CRITICAL issues: {sum(1 for i in storage.issues if i['severity']=='CRITICAL')}")
    print("LIVE SMOKE PASSED ✅")


if __name__ == "__main__":
    main()
