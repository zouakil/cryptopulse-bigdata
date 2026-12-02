"""Tab 2: Simple Historical Context, AI Forecast & Easy-to-Read Past Accuracy Check."""
from __future__ import annotations

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from src.dashboard.shared import (
    DRIVER_GROUP_LABELS,
    HEALTH_UI,
    VALUATION_UI,
    apply_clean_layout,
    available_symbols,
    coin_name,
    coin_short,
    get_db,
    kpi_card_html,
)


def _plot_fan(doc: dict, title: str, y_label: str) -> go.Figure:
    hist = pd.DataFrame(doc["history_tail"])
    fc = pd.DataFrame(doc["forecast_points"])
    fig = go.Figure()
    fig.add_trace(
        go.Scatter(x=hist["timestamp"], y=hist["actual"], name="Recent Price", line=dict(color="#94A3B8", width=2))
    )
    fig.add_trace(go.Scatter(x=fc["timestamp"], y=fc["p90"], name="Upper Range", line=dict(width=0), showlegend=False))
    fig.add_trace(
        go.Scatter(
            x=fc["timestamp"],
            y=fc["p10"],
            name="Likely Zone (80%)",
            fill="tonexty",
            fillcolor="rgba(59, 130, 246, 0.22)",
            line=dict(width=0),
        )
    )
    fig.add_trace(
        go.Scatter(x=fc["timestamp"], y=fc["p50"], name="Middle Forecast", line=dict(color="#3B82F6", dash="dash", width=2.4))
    )
    apply_clean_layout(fig, title_text=title, height=390)
    fig.update_yaxes(title_text=y_label)
    return fig


def _plot_track_record(traj: list[dict], symbol: str) -> go.Figure:
    """Compare what the AI predicted in 2025-2026 against what actually happened afterward."""
    tdf = pd.DataFrame(traj)
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=tdf["timestamp"], y=tdf["p90"], name="Upper Forecast", line=dict(width=0), showlegend=False))
    fig.add_trace(
        go.Scatter(
            x=tdf["timestamp"],
            y=tdf["p10"],
            name="AI Expected Range (80%)",
            fill="tonexty",
            fillcolor="rgba(59, 130, 246, 0.18)",
            line=dict(width=0),
        )
    )
    fig.add_trace(
        go.Scatter(x=tdf["timestamp"], y=tdf["p50"], name="AI Middle Prediction", line=dict(color="#3B82F6", dash="dot", width=1.9))
    )
    fig.add_trace(
        go.Scatter(x=tdf["timestamp"], y=tdf["actual"], name="Real Price That Happened", line=dict(color="#10B981", width=2.2))
    )
    apply_clean_layout(
        fig,
        title_text=f"AI Past Predictions vs Real {coin_short(symbol)} Price (2025–2026 Unseen Data)",
        height=400,
    )
    fig.update_yaxes(title_text="Price ($)")
    return fig


def render_valuation_ai() -> None:
    db = get_db()
    symbols = available_symbols()
    symbol = st.radio(
        "Select Coin",
        symbols,
        horizontal=True,
        format_func=coin_name,
        label_visibility="collapsed",
        key="val_coin",
    )
    st.caption("All charts below are educational market history and AI probability ranges — never financial advice.")

    rows = list(db["market_regimes"].find({"symbol": symbol}, {"_id": 0}).sort("date", 1))
    if not rows:
        st.info("Historical metrics are still processing. Check back shortly.")
        return

    df = pd.DataFrame(rows)
    df["date_dt"] = pd.to_datetime(df["date"])
    latest = df.iloc[-1]

    health_key = str(latest.get("market_health", "Neutral / Sideways"))
    h_label = HEALTH_UI.get(health_key, (health_key,))[0]
    val_key = str(latest.get("valuation_label", "Fair Value"))
    v_label = VALUATION_UI.get(val_key, (val_key,))[0]
    mayer = latest.get("mayer_multiple")
    vs_200 = (mayer - 1.0) * 100.0 if pd.notna(mayer) else None
    dd = latest.get("drawdown_ath_pct")

    odds = db["valuation_odds"].find_one(
        {"symbol": symbol, "market_health": health_key, "valuation_label": val_key},
        {"_id": 0},
    )

    # ---- Section 1: Where Does Price Stand Today? ----
    st.subheader(f"1. Where Does {coin_name(symbol)} Stand Historically?")
    k1, k2, k3, k4 = st.columns(4)
    k1.markdown(
        kpi_card_html("1-Year Price Position", f"{latest['price_pct_365d']:.0f}% up from 1y low", v_label, "#93C5FD"),
        unsafe_allow_html=True,
    )
    if vs_200 is not None:
        vs_txt = f"{abs(vs_200):.1f}% {'above' if vs_200 >= 0 else 'below'} avg"
    else:
        vs_txt = "n/a"
    k2.markdown(
        kpi_card_html("Vs 200-Day Average", vs_txt, f"Current mood: {h_label}", "#94A3B8"),
        unsafe_allow_html=True,
    )
    k3.markdown(
        kpi_card_html("Drop From All-Time High", f"{dd:.1f}%" if pd.notna(dd) else "n/a", "Distance below record peak"),
        unsafe_allow_html=True,
    )
    if odds:
        n_indep = int(odds.get("n_indep_30d") or max(1, round(odds["n_days"] / 30)))
        ci_pts = int(round((odds.get("ci95_30d") or 0.0) * 100))
        win30 = int(round(odds["win_rate_30d"] * 100))
        k4.markdown(
            kpi_card_html(
                "1-Month Historical Odds",
                f"{win30}% ended higher",
                f"Across {n_indep} past months (±{ci_pts}% wide margin — not a guarantee)",
                "#6EE7B7" if win30 >= 55 else "#CBD5E1",
            ),
            unsafe_allow_html=True,
        )
    else:
        k4.markdown(kpi_card_html("1-Month Historical Odds", "Building data"), unsafe_allow_html=True)

    fig_cycle = go.Figure()
    fig_cycle.add_trace(go.Scatter(x=df["date_dt"], y=df["close"], name="Price", line=dict(color="#3B82F6", width=2)))
    if "sma_200" in df.columns and df["sma_200"].notna().any():
        fig_cycle.add_trace(go.Scatter(x=df["date_dt"], y=df["sma_200"], name="200-Day Average Trend", line=dict(color="#F59E0B", dash="dash")))
    apply_clean_layout(
        fig_cycle,
        title_text=f"{coin_name(symbol)} Full History (2017–Today) vs 200-Day Trend",
        height=400,
    )
    fig_cycle.update_yaxes(type="log", title="Price ($, log scale)")
    st.plotly_chart(fig_cycle, width="stretch")

    c_left, c_right = st.columns([1.2, 1.0], gap="large")
    with c_left:
        st.markdown(f"**How {coin_short(symbol)} Behaved After Similar Price Zones (2017–2026)**")
        all_odds = list(db["valuation_odds"].find({"symbol": symbol}, {"_id": 0}))
        if all_odds:
            odf = pd.DataFrame(all_odds)
            n_indep_col = (
                odf["n_indep_30d"].fillna((odf["n_days"] / 30).clip(lower=1)).astype(int)
                if "n_indep_30d" in odf.columns
                else (odf["n_days"] / 30).clip(lower=1).astype(int)
            )
            ci_col = (
                (odf["ci95_30d"].fillna(0.0) * 100).round(0).astype(int)
                if "ci95_30d" in odf.columns
                else pd.Series([0] * len(odf))
            )
            show = pd.DataFrame(
                {
                    "Price Zone": odf["valuation_label"].map(lambda k: VALUATION_UI.get(k, (k,))[0]),
                    "Market Mood": odf["market_health"].map(lambda k: HEALTH_UI.get(k, (k,))[0]),
                    "Past Months": n_indep_col,
                    "Higher After 30d": (odf["win_rate_30d"] * 100).round(0).astype(int).astype(str) + "% ± " + ci_col.astype(str) + "%",
                    "Typical 1m Move": odf["median_ret_30d"].map(lambda x: f"{x * 100:+.1f}%"),
                    "Typical 3m Move": odf["median_ret_90d"].map(lambda x: f"{x * 100:+.1f}%"),
                }
            )
            st.dataframe(show, hide_index=True, width="stretch")

    with c_right:
        fwd_df = df.dropna(subset=["fwd_ret_30d"]).copy()
        if not fwd_df.empty:
            fwd_df["Next 30-Day Move (%)"] = fwd_df["fwd_ret_30d"] * 100.0
            fwd_df["Price Zone"] = fwd_df["valuation_label"].map(lambda k: VALUATION_UI.get(k, (k,))[0])
            order = [VALUATION_UI[k][0] for k in ("Deep Discount", "Cheap", "Fair Value", "Extended", "Overheated")]
            fig_box = px.box(
                fwd_df,
                x="Price Zone",
                y="Next 30-Day Move (%)",
                color="Price Zone",
                category_orders={"Price Zone": order},
            )
            fig_box.add_hline(y=0, line_dash="dot", line_color="#64748B")
            apply_clean_layout(
                fig_box,
                title_text="Range of Past 1-Month Gains & Losses by Price Zone",
                height=380,
                show_legend=False,
            )
            st.plotly_chart(fig_box, width="stretch")

    st.divider()

    # ---- Section 2: Unified AI Forecast ----
    st.subheader(f"2. AI Forecast for {coin_name(symbol)}")
    st.caption("One unified AI model combining price history, US economy data, and news headline sentiment.")
    c_14d = db["forecasts"].find_one({"symbol": symbol, "model": "chronos2", "horizon": "14d"}, {"_id": 0})
    c_24h = db["forecasts"].find_one({"symbol": symbol, "model": "chronos2", "horizon": "24h"}, {"_id": 0})

    if not c_14d:
        st.info("AI forecasts will appear once the GPU forecast job finishes.")
        return

    a1, a2, a3, a4 = st.columns(4)
    if c_14d.get("forecast_points"):
        last_pt = c_14d["forecast_points"][-1]
        a1.markdown(
            kpi_card_html("AI 14-Day Middle Target", f"${last_pt['p50']:,.2f}", f"Current price: ${c_14d['latest_close']:,.2f}"),
            unsafe_allow_html=True,
        )
        a2.markdown(
            kpi_card_html("Likely 14-Day Range", f"${last_pt['p10']:,.0f} – ${last_pt['p90']:,.0f}", "80% probability price stays inside this band"),
            unsafe_allow_html=True,
        )
    risk_lbl = str(c_14d.get("turbulence_risk", "Moderate"))
    up_prob = float(c_14d.get("up_prob_7d", 0.5)) * 100.0
    risk_clr = "#FCA5A5" if risk_lbl == "High" else ("#FDE68A" if risk_lbl == "Moderate" else "#6EE7B7")
    a3.markdown(
        kpi_card_html("Next-Week Turbulence Risk", risk_lbl, "Risk of unusually bumpy swings this week", risk_clr),
        unsafe_allow_html=True,
    )
    a4.markdown(
        kpi_card_html("7-Day Upside Chance", f"{up_prob:.0f}%", "Note: short-term direction is hard to predict"),
        unsafe_allow_html=True,
    )

    fc1, fc2 = st.columns(2, gap="large")
    with fc1:
        st.plotly_chart(_plot_fan(c_14d, "Next 14 Days: Expected Price Band", "Price ($)"), width="stretch")
    with fc2:
        if c_24h:
            st.plotly_chart(_plot_fan(c_24h, "Next 24 Hours: Expected Price Band", "Price ($)"), width="stretch")

    # ---- Section 3: AI Track Record ----
    st.divider()
    st.subheader(f"3. How Honest & Accurate Was the AI? ({coin_name(symbol)})")
    tr = c_14d.get("track_record", {})
    n_win = int(tr.get("windows") or 0)
    split_date = tr.get("split_date", "2025-01-01")
    st.caption(
        f"Tested on **{n_win} separate two-week periods** ({tr.get('test_days_covered', n_win * 14)} unseen real days from {split_date}–today), "
        f"with a strict 14-day gap before testing so the AI could not peek at future prices."
    )

    m1, m2, m3, m4 = st.columns(4)
    cov = (tr.get("p10_p90_coverage") or 0.0) * 100.0
    m1.markdown(
        kpi_card_html(
            "1. Range Accuracy",
            f"{cov:.0f}% inside AI zone",
            "Goal: 80% of real unseen days stay inside the blue zone.",
            "#6EE7B7" if cov >= 72 else "#FDE68A",
        ),
        unsafe_allow_html=True,
    )

    mae_m = tr.get("mae_model")
    mae_n = tr.get("mae_naive")
    skill = float(tr.get("mae_skill_pct") or 0.0)
    m2.markdown(
        kpi_card_html(
            "2. Average Price Error",
            f"${mae_m:,.0f} avg miss" if mae_m is not None else "n/a",
            f"Guessing 'price stays flat' missed by ${mae_n:,.0f} ({skill:+.1f}%). Exact crypto prices are nearly random.",
            "#FDE68A" if skill < 0 else "#6EE7B7",
        ),
        unsafe_allow_html=True,
    )

    n_turb = int(tr.get("n_turbulent") or 0)
    n_caught = int(tr.get("n_caught") or 0)
    naive_caught = int(tr.get("naive_caught") or 0)
    m3.markdown(
        kpi_card_html(
            "3. Storm / Swing Warning",
            f"Spotted {n_caught} of {n_turb}",
            f"AI warned early on {n_caught}/{n_turb} stormy weeks (simple rule got {naive_caught}/{n_turb}), with {tr.get('n_false_alarms', 0)} false alarms.",
            "#6EE7B7" if n_caught > naive_caught else "#CBD5E1",
        ),
        unsafe_allow_html=True,
    )

    dir_pct = (tr.get("dir_hit_rate") or 0.5) * 100.0
    ci_pct = (tr.get("dir_ci95") or 0.14) * 100.0
    naive_dir = (tr.get("naive_dir_rate") or 0.5) * 100.0
    has_edge = abs(dir_pct - 50.0) > ci_pct
    edge_note = (
        f"Beat simple rule ({naive_dir:.0f}%) cleanly."
        if has_edge
        else f"Close to a 50/50 coin flip (simple rule got {naive_dir:.0f}%). No clear edge on up vs down direction."
    )
    m4.markdown(
        kpi_card_html(
            f"4. Up vs Down ({n_win} Tests)",
            f"{dir_pct:.0f}% correct",
            edge_note,
            "#6EE7B7" if has_edge else "#94A3B8",
        ),
        unsafe_allow_html=True,
    )

    if c_24h and c_24h.get("track_record", {}).get("windows"):
        tr24 = c_24h["track_record"]
        st.caption(
            f"**Next-Day Check ({tr24['windows']} separate days):** "
            f"**{tr24['p10_p90_coverage'] * 100:.0f}%** of hours stayed inside AI range · "
            f"Average error **${tr24['mae_model']:,.1f}** vs **${tr24['mae_naive']:,.1f}** simple guess · "
            f"**{tr24['dir_hit_rate'] * 100:.0f}%** direction match."
        )

    v_left, v_right = st.columns([1.45, 1.0], gap="large")
    with v_left:
        traj = c_14d.get("eval_trajectory")
        if traj:
            st.plotly_chart(_plot_track_record(traj, symbol), width="stretch")

    with v_right:
        drivers = c_14d.get("driver_importance")
        if drivers:
            ddf = pd.DataFrame(drivers).copy()
            ddf["Driver"] = ddf["group"].map(lambda g: DRIVER_GROUP_LABELS.get(g, g))
            ddf = ddf.sort_values("importance_pct", ascending=True)
            fig_drv = px.bar(
                ddf,
                x="importance_pct",
                y="Driver",
                orientation="h",
                labels={"importance_pct": "Influence Share (%)", "Driver": ""},
            )
            apply_clean_layout(
                fig_drv,
                title_text="What Influences the AI Most?",
                height=400,
                show_legend=False,
            )
            fig_drv.update_layout(margin=dict(l=165, r=18, t=72, b=40))
            st.plotly_chart(fig_drv, width="stretch")
