# Design decisions & trade-offs

This is the decision log the brief asked for: every meaningful choice and the
reasoning behind it. Inline code comments explain the *local* "why"; this file
explains the *architectural* "why".

The guiding principle throughout is the user story: **an analyst who wants fresh
data they can trust, and to be told about problems as soon as possible.** When a
requirement pulled in two directions, I optimised for *trust + observability*
first and raw latency second (the 20-minute budget is generous, which signals
the same priority).

---

## 1. The central tension in the brief (and how it's resolved)

The brief is intentionally a little self-contradictory:

- *"data available as soon as possible"* → push everything through fast.
- *"no gaps / no late / no out-of-order / fully validated **before** landing in
  the final table"* → hold data back until it's proven correct.

**Resolution: a two-stage model with a watermark.** Data is ingested into a raw
(bronze) table within seconds, but only *promoted* into the trusted (silver)
table as a **contiguous, validated, ordered prefix** of the Binance trade
sequence. In the normal case (no gaps, clean data — i.e. essentially always)
promotion happens on the very next cycle, so end-to-end latency stays at a few
seconds. The watermark only *holds data back* when there is a real gap or a real
quality problem — exactly the cases where serving the data would break trust.

So we get "as soon as possible" **and** "only trustworthy data", without
choosing one over the other in the common case.

---

## 2. Data source: REST `/api/v3/aggTrades` polling (not WebSocket)

**Decision:** poll the public `aggTrades` REST endpoint, walking the
`aggTradeId` sequence with `fromId`.

**Why:**
- **Gap-free by construction.** `aggTradeId` is a per-symbol, gap-free,
  monotonically increasing integer. Paging with `fromId = lastSeen + 1` walks
  the sequence with no holes. This single fact gives us dedup *and* gap detection
  almost for free, and it's the strongest possible foundation for "data I can
  trust."
- **No auth, as required.** `aggTrades` needs no API key (unlike
  `historicalTrades`). `trades` can't paginate without a key, so `aggTrades` is
  the right public endpoint.
- **Simplicity.** A WebSocket stream gives lower latency but turns gap-freeness
  into *my* problem: on every disconnect/reconnect I'd have to detect the gap and
  backfill via REST anyway. REST polling at a 2s cadence already gives
  ~single-digit-second freshness — two orders of magnitude inside the 20-minute
  SLA — so the extra WebSocket machinery buys latency we don't need at the cost
  of complexity we'd rather avoid. "Keep it as simple as possible" wins here.

**Trade-off:** a few seconds more latency than a WebSocket. Accepted, because the
SLA is 20 minutes and the simplicity/robustness gain is large.

**Host:** default `data-api.binance.vision` — Binance's official public-data
mirror, no auth, and less likely to be regionally blocked than `api.binance.com`
(so `docker compose up` is more likely to work anywhere). Both are configurable.

---

## 3. OLAP engine: ClickHouse

**Decision:** ClickHouse.

**Why:**
- Purpose-built OLAP for exactly this shape of data (high-volume, append-mostly,
  time-series trades) and exactly this access pattern (an analyst running ad-hoc
  SQL).
- `ReplacingMergeTree` gives us dedup as a first-class engine feature.
- `MergeTree` partitioning + ordering keys are the canonical best-practice
  pattern the brief asks us to follow.
- Trivial to run from a single Docker image; great client tooling.

**Alternatives considered:** DuckDB (embedded — weaker story for a concurrent
writer + an analyst querying at the same time); Druid/Pinot/StarRocks (far more
moving parts than this needs). ClickHouse is the simplest tool that's clearly
*right* for the job.

---

## 4. Table model: bronze → silver + a quality/observability table

Three tables (see [`clickhouse/schema.sql`](clickhouse/schema.sql)):

- **`trades_raw` (bronze)** — append-only landing zone; everything we fetched.
  May contain duplicates. Powers "how much was ingested" and is the buffer the
  quality gate reads from. `ReplacingMergeTree(ingested_at)` so duplicates
  self-heal on merge.
- **`trades` (silver / final)** — the table the analyst trusts. **Invariant: for
  each symbol it is always a gap-free, ordered, validated, deduplicated prefix of
  the Binance aggTrade sequence.**
- **`data_quality_issues`** — every gap/quality event, so problems are visible
  "as soon as possible" (the dashboard reads straight from it).

**Why two stages:** the brief repeatedly says issues must be caught *"before
landing in the final table."* That language *is* a quality gate between raw
ingestion and the trusted table. Bronze/silver is the standard, well-understood
way to express it.

### How each hard requirement is met

| Requirement | Mechanism |
|---|---|
| **Deduped** | Promotion key is `aggTradeId`; each id is promoted exactly once (watermark). `ORDER BY (symbol, agg_trade_id)` + `ReplacingMergeTree` is a belt-and-braces safety net. |
| **Gaps noticed before final** | Promotion walks `aggTradeId` from the watermark; the first missing id stops promotion, is logged, and triggers a backfill. The final table never contains the gap. |
| **No out-of-order in final** | Rows are promoted strictly in `aggTradeId` order; the table is ordered by it. (Binance *event-time* can wobble vs id — that's surfaced as a WARNING, not allowed to reorder the canonical sequence.) |
| **No late data in final** | A row whose id is at/below the watermark is, by definition, already present → a duplicate → dropped. The watermark only advances over a contiguous validated run, so nothing can sneak in "behind" it. |
| **Other quality issues noticed** | Per-row checks (see §6) block promotion and log a CRITICAL issue. |

---

## 5. Schema fidelity: keep Binance's schema, add only operational metadata

**Decision:** every Binance `aggTrade` field is kept column-for-column
(`a,p,q,f,l,T,m,M` → typed columns). The only additions are `symbol` (the stream
is per-symbol so it isn't in the payload), `ingested_at`, `promoted_at`, and
`lag_ms`.

**Why:** the brief says "stick to the Binance schema as closely as possible
(minimal transformation), but follow OLAP best-practice." The metadata columns
aren't transformations of the trade data — they're the operational lineage we
*must* have to satisfy the trust + latency + lag-dashboard requirements. Prices
and quantities are stored as `Decimal(38,8)`, not floats: these are financial
values and float rounding is unacceptable.

**Lag is measured on Binance's clock, not ours.** `lag_ms` = (Binance server
time, sampled right after ingest each cycle) − `event_time`. Both endpoints come
from Binance's clock, so the metric is **immune to host/VM clock skew**. This
matters in practice: Docker-for-Mac runs Linux in a VM whose clock drifts behind
real time after the host sleeps, then NTP slews it forward. A naive
`promoted_at − event_time` lag (promoted_at = our wall clock) then goes
*spuriously negative* during the drift window and ramps back to 0 as NTP
corrects — a confusing artifact that has nothing to do with the pipeline. By
referencing Binance's clock for both sides we avoid it entirely. `promoted_at`
is still recorded (our wall clock) but only as audit lineage, never for lag.
(This is why `lag_ms` is a plain stored column populated by the ingestor, rather
than a `MATERIALIZED` expression over `promoted_at`.)

---

## 6. Data-quality checks I chose (and why these)

Blocking (CRITICAL — stop promotion, never let into the trusted table):
- `price <= 0` / `quantity <= 0` — economically impossible; a strong corruption
  signal.
- `last_trade_id < first_trade_id` — an aggregate trade must cover a valid range.
- `event_time` in the future (beyond clock skew) — clock/data problem.

Non-blocking (WARNING — surfaced for the analyst, doesn't reorder anything):
- `event_time` going backwards vs `aggTradeId` (Binance occasionally does this;
  it's informative, not a correctness break since id is the canonical order).
- Gaps that were detected **and** auto-healed by backfill (`GAP_FILLED`).

**Philosophy — "trust, but verify":** real Binance data is clean, so these
checks should essentially never fire. They exist as a **circuit breaker**: if
something *does* look wrong, we'd rather halt and alert than silently pass or
silently drop. A blocked row therefore freezes that symbol's final table and
raises a CRITICAL issue for a human — the most defensible stance for "data I can
trust." (Trade-off: a truly-bad row would stall a symbol; acceptable because it's
practically unreachable with real data and the alternative — serving suspect
data — is worse.)

---

## 7. Gap handling: detect → backfill → (only as a last resort) skip-with-alarm

Because we walk `fromId`, a gap can really only appear if one of *our* writes was
lost. So when promotion hits a missing id we **re-fetch from that id** and the
data comes back; the gap heals and is logged as detected-and-filled. Only if an
id is *truly* absent on Binance's side (practically impossible for aggregate
trades) and stays unfillable after a few attempts do we choose **liveness over a
permanent halt**: we log a CRITICAL gap and promote past the hole, leaving a
*known, alerted* discontinuity rather than freezing the pipeline forever. This
keeps the analyst's data flowing while making the rare problem loudly visible.

---

## 8. Orchestration: a supervised long-running loop, **not** Airflow/Dagster/Prefect

**Decision:** the "orchestration" is a single long-running Python process with a
fixed-cadence loop, supervised by Docker (`restart: unless-stopped`).

**Why:** a near-real-time poller that must be fresh within seconds is a
*streaming-ish* workload, not a batch DAG. Batch orchestrators are built for
minutes-to-hours scheduled runs and would drag in a scheduler, a metadata
database and a web server — heavy infrastructure that fights the latency goal and
earns its keep only at a scale and complexity we don't have here. The brief
explicitly says to add components only if they're *really* needed; a supervised
loop is the simplest thing that fully satisfies the requirement.

**Crash-safety without extra infra:** the loop holds *no durable state of its
own.* The fetch cursor is `max(aggTradeId)` in bronze and the watermark is
`max(aggTradeId)` in the (always-contiguous) final table — both re-derived from
ClickHouse on every cycle. So a restart just resumes exactly where it left off,
with no checkpoint store to manage.

---

## 9. Dashboard: Streamlit

**Decision:** a ~200-line read-only Streamlit app querying ClickHouse.

**Why:** the brief stresses simplicity and says infra won't be evaluated — "only
code and logic matter." A small Python file is far easier to read and defend in a
walkthrough than provisioned Grafana dashboard JSON plus a datasource plugin, and
it keeps the whole repo in one language. It shows exactly the four required
things: volume ingested, min/max/avg (and p95) lag vs Binance, late-data stats,
and data-quality issues — plus latency/volume time-series and a freshness
indicator. It auto-refreshes every 5s for a live view.

---

## 10. What I deliberately left out (3-hour box / "prioritise")

- **No historical backfill.** We anchor the trusted stream at ~now (small
  configurable lookback). The analyst wants *current* data for trading decisions;
  full history would be huge and slow to first value. Easy to add later via a
  one-off `startTime`-bounded job.
- **No auth / private endpoints / user-data** — out of scope; public data only.
- **Single-process, symbols handled sequentially.** With two symbols and a page
  cap per cycle this comfortably meets latency. The obvious scale-up is one
  thread/process (or partition) per symbol.
- **Default ClickHouse user, no password / no TLS.** Infra isn't evaluated;
  trivially hardened for real deployment.
- **Dashboard is read-only and unauthenticated.** Fine for a local demo.

---

## 11. How correctness was verified

- `tests/test_pipeline_logic.py` — deterministic tests (no network/DB) of the
  trust-critical logic: dedup + contiguous promotion, gap detection + backfill,
  invalid-row blocking, and full-backlog pagination.
- `tests/live_smoke.py` — runs the **real** Binance client + quality gate +
  promotion end-to-end and asserts the trusted output is contiguous, ordered and
  deduped, reporting observed lag. (Observed steady-state lag ≈ 2–4s.)

---

## 12. Growth optimizations (added after the initial 3-hour build)

- **Cursor/watermark queries are tail reads, not aggregates.** `max()/min()`
  re-scan every row of a symbol and get slower as tables grow; the equivalent
  `ORDER BY agg_trade_id DESC/ASC LIMIT 1` matches the sort key, so ClickHouse
  reads only the edge of each part — cost grows with the part count (~constant),
  not the row count. Measured: ~33k rows read instead of ~467k on a half-day
  table.
- **The watermark is cached in the ingestor's memory.** Derived from ClickHouse
  once per process start, then maintained as promotions happen — the ingestor is
  the only writer, so the cache can't go stale. Worst case after a crash between
  insert and cache update: a few rows re-promoted, which ReplacingMergeTree
  collapses — never a gap. Restart-safety is unchanged (re-derived on start).
- **`async_insert` is enabled server-side** (`clickhouse/users.d/async-inserts.xml`):
  ClickHouse buffers small inserts and flushes them as one data part, capping
  the part churn from the 2-second insert cadence. `wait_for_async_insert=1` is
  kept on so an acknowledged insert is really on disk — promotion reads bronze
  right after writing it, and durability of acked writes is part of the trust
  story. With a single sequential writer the batching win is modest today; it
  matters once more symbols/writers are added.
