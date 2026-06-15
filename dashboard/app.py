"""Pipeline-health dashboard (Streamlit): ingested volume, lag vs Binance,
late-data stats, data-quality issues. Why Streamlit: DECISIONS.md §9."""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

import clickhouse_connect
import pandas as pd
import plotly.express as px
import streamlit as st
from streamlit_autorefresh import st_autorefresh

SLA_SECONDS = int(os.getenv("SLA_SECONDS", "1200"))
WINDOW = os.getenv("DASHBOARD_WINDOW", "1 HOUR")  # lookback for time-windowed stats
HISTORY = os.getenv("DASHBOARD_HISTORY", "24 HOUR")  # scrollable-chart lookback; view opens on WINDOW

st.set_page_config(page_title="Binance Pipeline", layout="wide")
st_autorefresh(interval=5000, key="refresh")  # live view; re-runs every 5s


@st.cache_resource
def get_client():
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "clickhouse"),
        port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "default"),
        password=os.getenv("CLICKHOUSE_PASSWORD", ""),
    )


def q(sql: str) -> pd.DataFrame:
    try:
        return get_client().query_df(sql)
    except Exception as exc:  # noqa: BLE001
        st.error(f"query failed: {exc}")
        return pd.DataFrame()


def _window_timedelta(spec: str) -> pd.Timedelta:
    """'1 HOUR' / '30 MINUTE' / '2 DAY' (SQL INTERVAL spelling) -> Timedelta."""
    n, unit = spec.split()
    unit_code = {"SECOND": "s", "MINUTE": "m", "HOUR": "h", "DAY": "D"}[
        unit.upper().rstrip("S")]
    return pd.Timedelta(int(n), unit_code)


def _floor_15min(dt: datetime) -> datetime:
    return dt.replace(minute=dt.minute - dt.minute % 15, second=0, microsecond=0)


def time_range_controls() -> tuple[str, str]:
    """Two From/To datetime dropdowns (UTC, 15-min steps over the last
    HISTORY). 'To' defaults to 'now' so the charts keep following live data;
    picking a concrete time freezes the window for inspection."""
    newest = _floor_15min(datetime.now(timezone.utc))
    steps = int(_window_timedelta(HISTORY) / pd.Timedelta(minutes=15))
    options = [(newest - timedelta(minutes=15 * i)).strftime("%Y-%m-%d %H:%M")
               for i in range(steps + 1)]
    default_from = min(int(_window_timedelta(WINDOW) / pd.Timedelta(minutes=15)),
                       len(options) - 1)
    c_from, c_to = st.columns(2)
    from_s = c_from.selectbox("From (UTC)", options, index=default_from,
                              key="range_from")
    to_s = c_to.selectbox("To (UTC)", ["now"] + options, index=0, key="range_to")
    return from_s, to_s


def time_chart(df: pd.DataFrame, value_col: str, kind: str) -> None:
    """Time series for the selected From/To range. `df` is long-format:
    minute, symbol, <value_col>."""
    plot = px.bar if kind == "bar" else px.line
    fig = plot(df, x="minute", y=value_col, color="symbol")
    fig.update_xaxes(title=None)
    fig.update_yaxes(title=None)
    fig.update_layout(height=380,
                      legend=dict(title=None, orientation="h", y=1.02,
                                  yanchor="bottom"),
                      margin=dict(l=10, r=10, t=10, b=10))
    st.plotly_chart(fig, use_container_width=True)


st.title("📈 Binance Trade Pipeline — health")
st.caption(f"Auto-refreshing every 5s · SLA = {SLA_SECONDS}s · stats window = last {WINDOW}")

# --- Headline per-symbol KPIs ---------------------------------------------
# uniqExact instead of count(): ReplacingMergeTree may still hold physical
# duplicates until background merges run.
overview = q(f"""
    SELECT
        f.symbol                                            AS symbol,
        f.trusted                                           AS trusted,
        r.ingested                                          AS ingested,
        r.ingested - f.trusted                              AS in_flight,
        f.freshness_s                                       AS freshness_s,
        f.min_lag_s, f.avg_lag_s, f.max_lag_s, f.p95_lag_s,
        f.late_count, f.late_pct
    FROM
    (
        SELECT
            symbol,
            uniqExact(agg_trade_id)                                       AS trusted,
            round(dateDiff('millisecond', max(event_time), now64(3))/1000, 1) AS freshness_s,
            round(minIf(lag_ms, recent)/1000, 3)                         AS min_lag_s,
            round(avgIf(lag_ms, recent)/1000, 3)                         AS avg_lag_s,
            round(maxIf(lag_ms, recent)/1000, 3)                         AS max_lag_s,
            round(quantileIf(0.95)(lag_ms, recent)/1000, 3)              AS p95_lag_s,
            countIf(lag_ms > {SLA_SECONDS} * 1000 AND recent)            AS late_count,
            round(100 * countIf(lag_ms > {SLA_SECONDS} * 1000 AND recent)
                  / greatest(countIf(recent), 1), 3)                     AS late_pct
        FROM
        (
            SELECT symbol, agg_trade_id, event_time, lag_ms,
                   promoted_at > now() - INTERVAL {WINDOW} AS recent
            FROM binance.trades
        )
        GROUP BY symbol
    ) f
    LEFT JOIN
    (
        SELECT symbol, uniqExact(agg_trade_id) AS ingested
        FROM binance.trades_raw GROUP BY symbol
    ) r ON f.symbol = r.symbol
    ORDER BY f.symbol
""")

if overview.empty:
    st.info("Waiting for the first trades to land… (give the ingestor a few seconds)")
else:
    for _, row in overview.iterrows():
        st.subheader(row["symbol"])
        c = st.columns(6)
        c[0].metric("Trusted trades", f"{int(row['trusted']):,}")
        c[1].metric("Ingested (raw)", f"{int(row['ingested']):,}",
                    help="Rows pulled from Binance into the bronze table.")
        c[2].metric("In-flight / held", f"{int(row['in_flight']):,}",
                    help="Ingested but not yet promoted (normal small backlog, "
                         "or held behind a gap / quality issue).")
        c[3].metric("Freshness", f"{row['freshness_s']:.1f}s",
                    help="Age of the newest trusted trade vs now.")
        c[4].metric("Avg lag", f"{row['avg_lag_s']:.2f}s",
                    help="Average end-to-end pipeline latency (window).")
        c[5].metric("Late (> SLA)", f"{int(row['late_count'])}",
                    delta=f"{row['late_pct']:.2f}%", delta_color="inverse")

    st.markdown("**Lag detail (pipeline latency vs Binance, current window)**")
    st.dataframe(
        overview[["symbol", "min_lag_s", "avg_lag_s", "p95_lag_s",
                  "max_lag_s", "late_count", "late_pct"]]
        .rename(columns={"min_lag_s": "min lag (s)", "avg_lag_s": "avg lag (s)",
                         "p95_lag_s": "p95 lag (s)", "max_lag_s": "max lag (s)",
                         "late_count": "late count", "late_pct": "late %"}),
        hide_index=True, use_container_width=True)

# --- Time series -----------------------------------------------------------
st.caption(f"Pick a From/To range (UTC, 15-min steps, up to the last {HISTORY}). "
           "'To' = now keeps the charts following live data.")
from_s, to_s = time_range_controls()

if to_s != "now" and to_s <= from_s:
    st.warning("'From' must be earlier than 'To'.")
else:
    # Values come from our own generated option list, so inlining them is safe.
    from_sql = f"toDateTime('{from_s}:00', 'UTC')"
    to_sql = "now64(3)" if to_s == "now" else f"toDateTime('{to_s}:00', 'UTC')"
    left, right = st.columns(2)

    with left:
        st.markdown("**Pipeline latency over time** (avg lag, seconds)")
        lag_ts = q(f"""
            SELECT toStartOfMinute(promoted_at) AS minute, symbol,
                   round(avg(lag_ms)/1000, 3) AS avg_lag_s
            FROM binance.trades
            WHERE promoted_at BETWEEN {from_sql} AND {to_sql}
            GROUP BY minute, symbol ORDER BY minute
        """)
        if lag_ts.empty:
            st.caption("no data in the selected range")
        else:
            time_chart(lag_ts, "avg_lag_s", kind="line")

    with right:
        st.markdown("**Trade volume over time** (trusted trades/min)")
        vol_ts = q(f"""
            SELECT toStartOfMinute(event_time) AS minute, symbol,
                   uniqExact(agg_trade_id) AS trades
            FROM binance.trades
            WHERE event_time BETWEEN {from_sql} AND {to_sql}
            GROUP BY minute, symbol ORDER BY minute
        """)
        if vol_ts.empty:
            st.caption("no data in the selected range")
        else:
            time_chart(vol_ts, "trades", kind="bar")

# --- Ingested data volume over time ---------------------------------------
# Bronze, bucketed by ingested_at = true ingestion throughput (the trusted
# chart above is bucketed by event time). Bootstrap shows as one tall bar.
st.header("📥 Ingested data volume over time")
st.caption(f"Bronze table, bucketed by ingestion time over the last {WINDOW}. "
           "Left = trades ingested per minute (throughput); right = cumulative.")

ingest_ts = q(f"""
    SELECT toStartOfMinute(ingested_at) AS minute, symbol,
           uniqExact(agg_trade_id) AS trades
    FROM binance.trades_raw
    WHERE ingested_at > now() - INTERVAL {WINDOW}
    GROUP BY minute, symbol ORDER BY minute
""")

iv_left, iv_right = st.columns(2)
if ingest_ts.empty:
    iv_left.caption("no data yet")
else:
    # Gaps filled with 0 so the cumulative sum stays correct.
    wide = (ingest_ts.pivot(index="minute", columns="symbol", values="trades")
            .fillna(0).sort_index())
    with iv_left:
        st.markdown("**Ingested trades / minute**")
        st.bar_chart(wide)
    with iv_right:
        st.markdown("**Cumulative ingested trades (within window)**")
        st.area_chart(wide.cumsum())

# --- Data quality ----------------------------------------------------------
st.header("Data quality & gaps")

dq_counts = q(f"""
    SELECT issue_type, severity, count() AS events, sum(affected_count) AS affected
    FROM binance.data_quality_issues
    WHERE detected_at > now() - INTERVAL {WINDOW}
    GROUP BY issue_type, severity ORDER BY events DESC
""")
dq_left, dq_right = st.columns([1, 2])
with dq_left:
    st.markdown("**Issues by type (window)**")
    if dq_counts.empty:
        st.success("No data-quality issues detected in the window. ✅")
    else:
        st.dataframe(dq_counts, hide_index=True, use_container_width=True)

with dq_right:
    st.markdown("**Most recent issues**")
    recent = q("""
        SELECT detected_at, symbol, issue_type, severity,
               id_from, id_to, affected_count, detail
        FROM binance.data_quality_issues
        ORDER BY detected_at DESC LIMIT 200
    """)
    if recent.empty:
        st.caption("nothing logged yet")
    else:
        st.dataframe(recent, hide_index=True, use_container_width=True, height=320)
