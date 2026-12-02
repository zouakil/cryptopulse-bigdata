"""Tab 2: Historical Price Context & Unified Chronos-2 AI Outlook (plain English, zero advice jargon)."""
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
    fig.add_trace(go.Scatter(x=fc["timestamp"], y=fc["p90"], name="Upper 80%", line=dict(width=0), showlegend=False))
    fig.add_trace(
        go.Scatter(
            x=fc["timestamp"],
            y=fc["p10"],
            name="Expected 80% Range",
            fill="tonexty",
            fillcolor="rgba(59, 130, 246, 0.22)",
            line=dict(width=0),
        )
    )
    fig.add_trace(
        go.Scatter(x=fc["timestamp"], y=fc["p50"], name="Median AI Path", line=dict(color="#3B82F6", dash="dash", width=2.4))
    )
    apply_clean_layout(fig, title_text=title, height=390)
    fig.update_yaxes(title_text=y_label)
    return fig


def _plot_track_record(traj: list[dict], symbol: str) -> go.Figure:
    """Visual comparison of past non-overlapping out-of-sample AI corridors vs actual market prices."""
    tdf = pd.DataFrame(traj)
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=tdf["timestamp"], y=tdf["p90"], name="Upper AI Range", line=dict(width=0), showlegend=False))
    fig.add_trace(
        go.Scatter(
            x=tdf["timestamp"],
            y=tdf["p10"],
            name="Past AI 80% Corridor",
            fill="tonexty",
            fillcolor="rgba(59, 130, 246, 0.18)",
            line=dict(width=0),
        )
    )
    fig.add_trace(
        go.Scatter(x=tdf["timestamp"], y=tdf["p50"], name="Past AI Median Forecast", line=dict(color="#3B82F6", dash="dot", width=2.0))
    )
    fig.add_trace(
        go.Scatter(x=tdf["timestamp"], y=tdf["actual"], name="What Actually Happened", line=dict(color="#10B981", width=2.2))
    )
    apply_clean_layout(
        fig,
        title_text=f"Past Out-of-Sample AI Forecasts vs Actual {coin_short(symbol)} Price (No Future Data Used)",
        height=390,
    )
    fig.update_yaxes(title_text="USDT")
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
    st.caption(
        "Historical statistical context (2017–2026) and unified Chronos-2 AI forecasts with lagged macro & FinBERT news — "
        "informational only, not financial advice."
    )

    rows = list(db["market_regimes"].find({"symbol": symbol}, {"_id": 0}).sort("date", 1))
    if not rows:
        st.info("Historical regime context is still processing. Check back shortly.")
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

    # ---- Section 1: Historical Price Context ----
    st.subheader(f"Historical Price Context — {coin_name(symbol)}")
    k1, k2, k3, k4 = st.columns(4)
    k1.markdown(
        kpi_card_html("1-Year Price Position", f"{latest['price_pct_365d']:.0f}% of 1y range", v_label, "#93C5FD"),
        unsafe_allow_html=True,
    )
    k2.markdown(
        kpi_card_html("Vs 200-Day Average", f"{vs_200:+.1f}%" if vs_200 is not None else "n/a", h_label, "#94A3B8"),
        unsafe_allow_html=True,
    )
    k3.markdown(
        kpi_card_html("Below All-Time High", f"{dd:.1f}%" if pd.notna(dd) else "n/a", "Current distance from record high"),
        unsafe_allow_html=True,
    )
    if odds:
        n_indep = int(odds.get("n_indep_30d") or max(1, round(odds["n_days"] / 30)))
        ci_pts = int(round((odds.get("ci95_30d") or 0.0) * 100))
        win30 = int(round(odds["win_rate_30d"] * 100))
        k4.markdown(
            kpi_card_html(
                "Historical 30d Up-Rate",
                f"{win30}% ± {ci_pts}%",
                f"{n_indep} independent 30d periods ({odds['n_days']} overlapping days)",
                "#6EE7B7" if win30 >= 55 else "#CBD5E1",
            ),
            unsafe_allow_html=True,
        )
    else:
        k4.markdown(kpi_card_html("Historical 30d Up-Rate", "Building data"), unsafe_allow_html=True)

    fig_cycle = go.Figure()
    fig_cycle.add_trace(go.Scatter(x=df["date_dt"], y=df["close"], name="Price", line=dict(color="#3B82F6", width=2)))
    if "sma_200" in df.columns and df["sma_200"].notna().any():
        fig_cycle.add_trace(go.Scatter(x=df["date_dt"], y=df["sma_200"], name="200-Day Average Trend", line=dict(color="#F59E0B", dash="dash")))
    apply_clean_layout(
        fig_cycle,
        title_text=f"{coin_name(symbol)} Multi-Year Price vs 200-Day Trend",
        height=400,
    )
    fig_cycle.update_yaxes(type="log", title="Price (USDT, log scale)")
    st.plotly_chart(fig_cycle, width="stretch")

    c_left, c_right = st.columns([1.2, 1.0], gap="large")
    with c_left:
        st.markdown(f"**How {coin_short(symbol)} Moved After Similar Historical Zones (Informational Context)**")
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
                    "Price Range": odf["valuation_label"].map(lambda k: VALUATION_UI.get(k, (k,))[0]),
                    "Market State": odf["market_health"].map(lambda k: HEALTH_UI.get(k, (k,))[0]),
                    "Indep. Periods (Days)": n_indep_col.astype(str) + " (~" + odf["n_days"].astype(str) + "d)",
                    "30d Up-Rate (±95%)": (odf["win_rate_30d"] * 100).round(0).astype(int).astype(str) + "% ± " + ci_col.astype(str) + "%",
                    "Typical 30d": odf["median_ret_30d"].map(lambda x: f"{x * 100:+.1f}%"),
                    "Typical 90d": odf["median_ret_90d"].map(lambda x: f"{x * 100:+.1f}%"),
                }
            )
            st.dataframe(show, hide_index=True, width="stretch")
            st.caption("Overlapping daily windows share days across 30d horizons; confidence margins above reflect truly independent 30-day blocks.")

    with c_right:
        fwd_df = df.dropna(subset=["fwd_ret_30d"]).copy()
        if not fwd_df.empty:
            fwd_df["Next 30d Change (%)"] = fwd_df["fwd_ret_30d"] * 100.0
            fwd_df["Price Range"] = fwd_df["valuation_label"].map(lambda k: VALUATION_UI.get(k, (k,))[0])
            order = [VALUATION_UI[k][0] for k in ("Deep Discount", "Cheap", "Fair Value", "Extended", "Overheated")]
            fig_box = px.box(
                fwd_df,
                x="Price Range",
                y="Next 30d Change (%)",
                color="Price Range",
                category_orders={"Price Range": order},
            )
            fig_box.add_hline(y=0, line_dash="dot", line_color="#64748B")
            apply_clean_layout(
                fig_box,
                title_text="Spread of Past 30-Day Returns by Price Zone",
                height=380,
                show_legend=False,
            )
            st.plotly_chart(fig_box, width="stretch")

    st.divider()

    # ---- Section 2: Unified Chronos-2 AI Forecast ----
    st.subheader(f"Unified CryptoPulse AI Outlook — {coin_name(symbol)}")
    c_14d = db["forecasts"].find_one({"symbol": symbol, "model": "chronos2", "horizon": "14d"}, {"_id": 0})
    c_24h = db["forecasts"].find_one({"symbol": symbol, "model": "chronos2", "horizon": "24h"}, {"_id": 0})

    if not c_14d:
        st.info("Unified Chronos-2 LoRA forecasts will appear once the GPU forecast job finishes.")
        return

    a1, a2, a3, a4 = st.columns(4)
    if c_14d.get("forecast_points"):
        last_pt = c_14d["forecast_points"][-1]
        a1.markdown(
            kpi_card_html("AI 14-Day Median Estimate", f"${last_pt['p50']:,.2f}", f"Latest close: ${c_14d['latest_close']:,.2f}"),
            unsafe_allow_html=True,
        )
        a2.markdown(
            kpi_card_html("Expected 14-Day 80% Range", f"${last_pt['p10']:,.0f} – ${last_pt['p90']:,.0f}", "10th to 90th percentile corridor"),
            unsafe_allow_html=True,
        )
    risk_lbl = str(c_14d.get("turbulence_risk", "Moderate"))
    up_prob = float(c_14d.get("up_prob_7d", 0.5)) * 100.0
    risk_clr = "#FCA5A5" if risk_lbl == "High" else ("#FDE68A" if risk_lbl == "Moderate" else "#6EE7B7")
    a3.markdown(
        kpi_card_html("7-Day Volatility Risk", risk_lbl, "Predicted swing regime vs history", risk_clr),
        unsafe_allow_html=True,
    )
    a4.markdown(
        kpi_card_html("7-Day Upside Odds (AI Band)", f"{up_prob:.0f}%", "Directional coin-flip uncertainty applies", "#93C5FD"),
        unsafe_allow_html=True,
    )

    fc1, fc2 = st.columns(2, gap="large")
    with fc1:
        st.plotly_chart(_plot_fan(c_14d, "Expected +14 Day Price Range (Chronos-2 + Macro/News)", "USDT"), width="stretch")
    with fc2:
        if c_24h:
            st.plotly_chart(_plot_fan(c_24h, "Expected +24 Hour Price Range (Hourly Chronos-2)", "USDT"), width="stretch")

    # ---- Section 3: Everyday-Investor AI Track Record (Replaces Confusion Matrix) ----
    st.divider()
    st.subheader(f"AI Track Record — How Accurate Was It? ({coin_name(symbol)})")
    tr = c_14d.get("track_record", {})
    n_win = int(tr.get("windows") or 0)
    embargo = int(tr.get("embargo_days") or 14)
    train_end = tr.get("train_end_date", "2024-12-18")
    split_date = tr.get("split_date", "2025-01-01")
    st.caption(
        f"Tested across **{n_win} independent non-overlapping 14-day windows** ({tr.get('test_days_covered', n_win * 14)} unseen days "
        f"since {split_date}), after a strict **{embargo}-day purge gap** after training ended ({train_end}) — always compared against a naive baseline."
    )

    m1, m2, m3, m4 = st.columns(4)
    # 1. Price Corridor Reliability
    cov = (tr.get("p10_p90_coverage") or 0.0) * 100.0
    m1.markdown(
        kpi_card_html(
            "Price Corridor Reliability",
            f"{cov:.0f}% inside 80% zone",
            f"Target: 80% across {tr.get('test_days_covered', n_win * 14)} unseen days",
            "#6EE7B7" if cov >= 72 else "#FDE68A",
        ),
        unsafe_allow_html=True,
    )

    # 2. Average Dollar Error vs Naive Flat Guess
    mae_m = tr.get("mae_model")
    mae_n = tr.get("mae_naive")
    skill = float(tr.get("mae_skill_pct") or 0.0)
    m2.markdown(
        kpi_card_html(
            "Price Error vs Simple Guess",
            f"${mae_m:,.0f} avg error" if mae_m is not None else "n/a",
            f"{skill:+.1f}% vs flat guess (${mae_n:,.0f})" if mae_n else "",
            "#FDE68A" if skill < 0 else "#6EE7B7",
        ),
        unsafe_allow_html=True,
    )

    # 3. Volatility / Turbulence Early Warning
    n_turb = int(tr.get("n_turbulent") or 0)
    n_caught = int(tr.get("n_caught") or 0)
    naive_caught = int(tr.get("naive_caught") or 0)
    m3.markdown(
        kpi_card_html(
            "Turbulence Early Warning",
            f"Caught {n_caught} / {n_turb} spikes",
            f"Naive caught {naive_caught} / {n_turb} ({tr.get('n_false_alarms', 0)} AI false alarms over {n_win} checks)",
            "#6EE7B7" if n_caught > naive_caught else "#CBD5E1",
        ),
        unsafe_allow_html=True,
    )

    # 4. Direction Accuracy + Honest Statistical Edge Disclosure
    dir_pct = (tr.get("dir_hit_rate") or 0.5) * 100.0
    ci_pct = (tr.get("dir_ci95") or 0.14) * 100.0
    naive_dir = (tr.get("naive_dir_rate") or 0.5) * 100.0
    has_edge = abs(dir_pct - 50.0) > ci_pct
    edge_note = (
        f"vs {naive_dir:.0f}% naive guess (statistically clear edge)"
        if has_edge
        else f"vs {naive_dir:.0f}% naive guess (±{ci_pct:.0f}% coin-flip margin — no clear directional edge)"
    )
    m4.markdown(
        kpi_card_html(
            f"14d Direction Calls (N={n_win})",
            f"{dir_pct:.0f}% accurate",
            edge_note,
            "#6EE7B7" if has_edge else "#94A3B8",
        ),
        unsafe_allow_html=True,
    )

    if c_24h and c_24h.get("track_record", {}).get("windows"):
        tr24 = c_24h["track_record"]
        st.caption(
            f"**24-Hour Check ({tr24['windows']} non-overlapping days):** "
            f"Median error **${tr24['mae_model']:,.1f}** vs naive **${tr24['mae_naive']:,.1f}** "
            f"({tr24['mae_skill_pct']:+.1f}%), **{tr24['p10_p90_coverage'] * 100:.0f}%** inside 80% corridor, "
            f"**{tr24['dir_hit_rate'] * 100:.0f}%** directional match."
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
                labels={"importance_pct": "Chronos-2 Sensitivity Share (%)", "Driver": ""},
            )
            apply_clean_layout(
                fig_drv,
                title_text="What Moves the AI Model Most?",
                height=390,
                show_legend=False,
            )
            fig_drv.update_layout(margin=dict(l=150, r=18, t=72, b=40))
            st.plotly_chart(fig_drv, width="stretch")
