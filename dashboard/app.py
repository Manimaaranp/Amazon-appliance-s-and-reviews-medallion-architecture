"""Streamlit dashboard: one chart per business objective + a small data-health strip.
Both charts join the real reviews (AWS S3) with the real product catalogue (PostgreSQL) on parent_asin.
Reads only the gold and ops schemas in Postgres and refreshes itself, so new data that the pipeline
processes appears without any manual action."""
from __future__ import annotations

import os
import sys

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from streamlit_autorefresh import st_autorefresh

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from pipeline import config, db  # noqa: E402

REFRESH_SECONDS = 15
BLUE, ORANGE = "#257de0", "#f47230"
TEXT_MUTED = "#5f5f5f"

st.set_page_config(page_title="Amazon Appliances: brand trust & price vs. rating", page_icon="🧺", layout="wide")
st_autorefresh(interval=REFRESH_SECONDS * 1000, key="refresh")


def q(sql: str, params: dict | None = None) -> pd.DataFrame:
    try:
        return db.query_df(sql, params)
    except Exception:
        return pd.DataFrame()


def style(fig: go.Figure, height: int) -> go.Figure:
    fig.update_layout(
        height=height, margin=dict(l=8, r=8, t=8, b=8), plot_bgcolor="white", paper_bgcolor="white",
        font=dict(color="#191919", size=13), legend=dict(orientation="h", y=1.06, x=0, title=None),
        hoverlabel=dict(bgcolor="white"), bargap=0.3,
    )
    fig.update_xaxes(showgrid=False, linecolor="#d9d9d9", title=None)
    fig.update_yaxes(gridcolor="#eeeeee", zeroline=False, title=None)
    return fig


def fmt(n) -> str:
    return "–" if n is None or pd.isna(n) else f"{int(n):,}"


STAR_TICKS = dict(tickvals=[0, 1, 2, 3, 4, 5], ticktext=["0", "1 ★", "2 ★", "3 ★", "4 ★", "5 ★"])

kpis = q("SELECT * FROM gold.kpis")
st.title("🧺 Amazon Appliances: which brands do customers trust, and does price matter?")
if kpis.empty:
    st.info("The pipeline is building the first version of the data (a few minutes after the first start). "
            "This page refreshes by itself.")
    st.stop()
k = kpis.iloc[0]
st.caption(
    f"Refreshed {pd.Timestamp(k['refreshed_at']).tz_convert('Europe/Berlin'):%d %b %Y %H:%M:%S} (Berlin) by "
    f"pipeline run #{int(k['run_id'])} · auto-refresh every {REFRESH_SECONDS}s · Source: Amazon Reviews 2023, "
    "category Appliances (McAuley Lab, UC San Diego; Hou et al., 2024)"
)

# ------------------------------------------------------------------ what is in each source
s3_col, db_col, join_col = st.columns(3)
with s3_col:
    st.markdown("**☁️ AWS S3: customer reviews**")
    st.metric("Reviews", fmt(k["reviews"]))
    st.caption(f"{fmt(k['reviewed_products'])} products reviewed · {fmt(k['review_files'])} file(s) · "
               f"{pd.Timestamp(k['first_review']):%b %Y} – {pd.Timestamp(k['last_review']):%b %Y} · "
               "used: star rating per review")
with db_col:
    st.markdown("**🐘 PostgreSQL: product catalogue**")
    st.metric("Products", fmt(k["products"]))
    st.caption(f"{fmt(k['brands'])} brands · {fmt(k['products_with_price'])} products with a price · "
               "used: brand (store) and price")
with join_col:
    st.markdown("**🔗 Joined on product id (parent_asin)**")
    matched_share = k["reviews_matched"] / k["reviews"] if k["reviews"] else 0
    st.metric("Reviews matched to a product", fmt(k["reviews_matched"]),
              help="Reviews whose product is in the catalogue")
    st.caption(f"{matched_share:.1%} of all reviews · {fmt(k['reviews_with_price'])} of them have a price")

st.divider()

# ------------------------------------------------------------------ Objective 1
st.subheader("① Which brands do customers trust most and least?")
st.caption(f"Average star rating of all reviews per brand. Only brands with at least {config.MIN_BRAND_REVIEWS:,} "
           f"reviews are ranked ({fmt(k['brands_ranked'])} brands). Brand from PostgreSQL, ratings from S3.")
trust = q("SELECT * FROM gold.brand_trust ORDER BY rank")
if trust.empty:
    st.write("Not enough reviews per brand yet.")
else:
    trust = trust.sort_values("avg_rating")
    trust["label"] = [f"{r:.2f} ★  ·  {int(n):,} reviews" for r, n in zip(trust["avg_rating"], trust["reviews"])]
    fig = px.bar(trust, x="avg_rating", y="brand", orientation="h", color="group", text="label",
                 color_discrete_map={"Most trusted (top 10)": BLUE, "Least trusted (bottom 10)": ORANGE},
                 category_orders={"group": ["Most trusted (top 10)", "Least trusted (bottom 10)"]},
                 custom_data=["reviews", "products", "share_1_2_star"])
    fig.update_traces(textposition="outside", textfont=dict(color=TEXT_MUTED, size=12), cliponaxis=False,
                      marker_line_width=0,
                      hovertemplate="<b>%{y}</b><br>Average rating %{x:.2f} ★<br>%{customdata[0]:,} reviews of "
                                    "%{customdata[1]:,} products<br>1–2 ★ reviews: %{customdata[2]:.1%}"
                                    "<extra></extra>")
    fig.update_xaxes(range=[0, 6.4], **STAR_TICKS)
    fig.update_yaxes(categoryorder="array", categoryarray=trust["brand"].tolist())
    st.plotly_chart(style(fig, 70 + 30 * len(trust)), use_container_width=True)
    with st.expander("Table view"):
        st.dataframe(trust.sort_values("rank")[["rank", "group", "brand", "avg_rating", "reviews", "products",
                                                "share_1_2_star"]],
                     hide_index=True, use_container_width=True,
                     column_config={"avg_rating": st.column_config.NumberColumn("avg rating", format="%.2f ★"),
                                    "share_1_2_star": st.column_config.NumberColumn("1–2 ★ share", format="%.3f")})

st.divider()

# ------------------------------------------------------------------ Objective 2
st.subheader("② Does paying more get you a better-rated appliance?")
st.caption("Average star rating of all reviews per price band of the product. Price from PostgreSQL, "
           "ratings from S3. Products without a price in the catalogue are not in this chart.")
bands = q("SELECT * FROM gold.rating_by_price ORDER BY band_order")
if bands.empty or bands["reviews"].sum() == 0:
    st.write("No priced products with reviews yet.")
else:
    shown = bands[bands["reviews"] > 0].copy()
    shown["label"] = [f"{r:.2f} ★<br>{int(n):,} reviews" for r, n in zip(shown["avg_rating"], shown["reviews"])]
    fig = px.bar(shown, x="price_band", y="avg_rating", text="label", color_discrete_sequence=[BLUE],
                 custom_data=["reviews", "products", "median_price", "share_4_5_star"])
    fig.update_traces(textposition="outside", textfont=dict(color=TEXT_MUTED, size=12), cliponaxis=False,
                      marker_line_width=0,
                      hovertemplate="<b>%{x}</b><br>Average rating %{y:.2f} ★<br>%{customdata[0]:,} reviews of "
                                    "%{customdata[1]:,} products<br>Median price $%{customdata[2]:,.2f}<br>"
                                    "4–5 ★ reviews: %{customdata[3]:.1%}<extra></extra>")
    fig.update_yaxes(range=[0, 6], **STAR_TICKS)
    fig.update_xaxes(categoryorder="array", categoryarray=config.PRICE_BAND_LABELS)
    st.plotly_chart(style(fig, 380), use_container_width=True)
    lo, hi = shown.iloc[0], shown.iloc[-1]
    esc = lambda t: str(t).replace("$", "\\$")  # noqa: E731  ($ would start a formula in markdown)
    st.markdown(f"**{esc(hi['price_band'])}**: **{hi['avg_rating']:.2f} ★** on average · **{esc(lo['price_band'])}**: "
                f"**{lo['avg_rating']:.2f} ★** · difference **{hi['avg_rating'] - lo['avg_rating']:+.2f} ★**")

st.divider()

# ------------------------------------------------------------------ data health (observability)
st.subheader("🩺 Data health")
runs = q("SELECT * FROM ops.pipeline_runs ORDER BY run_id DESC LIMIT 50")
latest = q("SELECT DISTINCT ON (layer, entity) * FROM ops.dq_metrics ORDER BY layer, entity, measured_at DESC")
events = q("SELECT * FROM ops.schema_events WHERE detected_at > now() - interval '24 hours' ORDER BY event_id DESC")
quarantined = q("SELECT count(*) AS n FROM ops.ingested_objects WHERE status='quarantined'")

alerts = []
if not runs.empty and runs.iloc[0]["status"] == "failed":
    alerts.append(("critical", f"Last pipeline run #{runs.iloc[0]['run_id']} failed: {str(runs.iloc[0]['error'])[:200]}"))
last_ok = runs[runs["status"] == "success"]["finished_at"].max() if not runs.empty else None
if last_ok is not None and pd.notna(last_ok):
    age_min = (pd.Timestamp.now(tz="UTC") - pd.Timestamp(last_ok)).total_seconds() / 60
    if age_min > config.ALERT_FRESHNESS_MINUTES:
        alerts.append(("warning", f"Data is {age_min:.0f} min old (threshold {config.ALERT_FRESHNESS_MINUTES} min)."))
for _, r in latest.iterrows():
    if r["duplicate_rate"] is not None and float(r["duplicate_rate"]) > config.ALERT_DUPLICATE_RATE:
        level = "critical" if r["layer"] == "bronze" else "warning"
        scope = "newest batch of" if r["layer"] == "bronze" else "all data received for"
        alerts.append((level, f"High duplicate rate in {scope} {r['entity']}: {float(r['duplicate_rate']):.1%} "
                              f"(threshold {config.ALERT_DUPLICATE_RATE:.0%})"))
    limit = config.ALERT_ORPHAN_RATE if r["layer"] == "gold" else config.ALERT_INVALID_RATE
    if r["invalid_rate"] is not None and float(r["invalid_rate"]) > limit:
        what = "unmatched-review" if r["layer"] == "gold" else "invalid-row"
        alerts.append(("warning", f"High {what} rate in {r['layer']}/{r['entity']}: {float(r['invalid_rate']):.1%} "
                                  f"(threshold {limit:.0%})"))
if not events.empty:
    for _, e in events[events["severity"] == "error"].iterrows():
        alerts.append(("critical", f"Schema problem in {e['source']}: {e['event']} → file quarantined"))
    n_warn = int((events["severity"] == "warning").sum())
    if n_warn:
        alerts.append(("warning", f"{n_warn} schema change(s) in the last 24h were detected and handled automatically."))

bronze_rv = latest[(latest["layer"] == "bronze") & (latest["entity"] == "reviews")] if not latest.empty else latest
silver = latest[latest["layer"] == "silver"] if not latest.empty else latest
c = st.columns(5)
if not runs.empty:
    c[0].metric("Last pipeline run", f"#{runs.iloc[0]['run_id']} · {runs.iloc[0]['status']}")
c[1].metric("Duplicates in newest review batch",
            f"{float(bronze_rv['duplicate_rate'].iloc[0]):.1%}" if not bronze_rv.empty else "–")
c[2].metric("Invalid rows (silver)", f"{int(silver['invalid_rows'].sum()):,}" if not silver.empty else "–")
c[3].metric("Quarantined files", int(quarantined["n"].iloc[0]) if not quarantined.empty else 0)
c[4].metric("Schema events (24 h)", len(events))

if not alerts:
    st.success("✅ All checks passing: last run succeeded, data fresh, duplicate and invalid rates under threshold.")
for level, msg in sorted(alerts, key=lambda a: a[0] != "critical"):
    (st.error if level == "critical" else st.warning)(("⛔ " if level == "critical" else "⚠️ ") + msg)

with st.expander("Details: data-quality metrics, schema events, run history"):
    if not latest.empty:
        show = latest[["layer", "entity", "measured_at", "rows_in", "rows_out", "duplicate_rows", "duplicate_rate",
                       "invalid_rows", "invalid_rate", "null_rate"]].copy()
        order = {"bronze": 0, "silver": 1, "gold": 2}
        show = show.sort_values(["layer", "entity"], key=lambda s: s.map(order) if s.name == "layer" else s)
        st.dataframe(show, hide_index=True, use_container_width=True)
        st.caption("bronze = newest batch only (duplicates = rows whose key already existed) · silver = whole "
                   "cleaned table · gold = reviews that could not be matched to a product")
    if not events.empty:
        st.dataframe(events[["detected_at", "severity", "entity", "source", "event", "details"]],
                     hide_index=True, use_container_width=True)
    if not runs.empty:
        st.dataframe(runs[["run_id", "status", "started_at", "duration_s", "trigger", "error"]],
                     hide_index=True, use_container_width=True)
