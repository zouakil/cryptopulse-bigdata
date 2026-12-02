"""Tab 3: Economy Releases, 1-Second & 1-Minute Cross-Coin Sync, and FinBERT News Explorer."""
from __future__ import annotations

import html

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

from src.dashboard.shared import (
    apply_clean_layout,
    available_symbols,
    coin_name,
    coin_short,
    format_age,
    get_db,
    load_recent_articles,
    tone_pill,
)

EVENT_NAMES = {
    "CPI": "Inflation (CPI)",
    "PCE": "Core Spending Inflation (PCE)",
    "PPI": "Producer Inflation (PPI)",
    "NFP": "US Jobs Report (NFP)",
    "FOMC": "Fed Interest Rate Decision",
    "CTRL": "Ordinary Non-Event Days",
}


def render_macro_news_sync() -> None:
    db = get_db()
    symbols = available_symbols()

    top_c1, top_c2 = st.columns([1.5, 1.0])
    symbol = top_c1.radio(
        "Focus Coin",
        symbols,
        horizontal=True,
        format_func=coin_name,
        label_visibility="collapsed",
        key="mns_coin",
    )
    regime_opt = top_c2.radio(
        "Cycle Filter",
        ["ALL", "Bull", "Bear", "Sideways"],
        horizontal=True,
        format_func=lambda r: "All Cycles" if r == "ALL" else f"{r} Market",
        label_visibility="collapsed",
        key="mns_reg",
    )

    # ---- Section 1: US Economic Releases Impact ----
    st.subheader("How US Economic Releases Move Crypto")
    curves = list(db["event_studies"].find({"study_type": "q3_curve", "symbol": symbol, "regime": regime_opt}, {"_id": 0}))
    boxes = list(db["event_studies"].find({"study_type": "q3_box", "symbol": symbol}, {"_id": 0}))

    if curves and boxes:
        cdf = pd.DataFrame(curves).sort_values(["event_type", "rel_min"])
        cdf["Release Type"] = cdf["event_type"].map(lambda k: EVENT_NAMES.get(k, k))
        bdf = pd.DataFrame(boxes)
        bdf_view = bdf if regime_opt == "ALL" else bdf[bdf["regime"] == regime_opt]
        bdf_view = bdf_view.copy()
        bdf_view["Release Type"] = bdf_view["event_type"].map(lambda k: EVENT_NAMES.get(k, k))

        cpi_med = bdf_view[bdf_view["event_type"] == "CPI"]["peak_abn_volume"].median()
        ctrl_med = bdf_view[bdf_view["event_type"] == "CTRL"]["peak_abn_volume"].median()
        if pd.notna(cpi_med) and pd.notna(ctrl_med) and ctrl_med > 0:
            st.info(
                f"Right around US macro releases, **{coin_short(symbol)}** median peak trading volume rises "
                f"**{cpi_med:.1f}x** baseline on Inflation (CPI) days versus **{ctrl_med:.1f}x** on ordinary days."
            )

        e1, e2 = st.columns(2, gap="large")
        with e1:
            fig_qv = px.line(
                cdf,
                x="rel_min",
                y="med_abn_volume",
                color="Release Type",
                labels={"rel_min": "Minutes Before / After Release", "med_abn_volume": "Volume vs Baseline", "Release Type": ""},
            )
            fig_qv.add_vline(x=0, line_dash="dash", line_color="#EF4444", annotation_text="Release Time")
            apply_clean_layout(fig_qv, title_text="Trading Volume Around US Release (x baseline)", height=420)
            st.plotly_chart(fig_qv, width="stretch")

        with e2:
            shocks_only = bdf[bdf["event_type"] != "CTRL"].copy()
            shocks_only["Release Type"] = shocks_only["event_type"].map(lambda k: EVENT_NAMES.get(k, k))
            fig_box = px.box(
                shocks_only,
                x="Release Type",
                y="peak_abs_ret_bps",
                color="regime",
                labels={"peak_abs_ret_bps": "Peak 1-Min Move (bps)", "Release Type": "", "regime": ""},
            )
            apply_clean_layout(fig_box, title_text="Price Shock Magnitude: Bull vs Bear Markets (bps)", height=420)
            st.plotly_chart(fig_box, width="stretch")

        with st.expander("Recent US Economic Releases & Crypto Moves"):
            recent_ev = bdf[bdf["event_type"] != "CTRL"].sort_values("event_date", ascending=False).head(20)
            st.dataframe(
                pd.DataFrame(
                    {
                        "Date": recent_ev["event_date"],
                        "Report": recent_ev["event_type"].map(lambda k: EVENT_NAMES.get(k, k)),
                        "Market Cycle": recent_ev["regime"],
                        "Outcome": recent_ev["direction"].str.capitalize(),
                        "30m Coin Move (%)": recent_ev["ret_30m_pct"].round(2),
                        "Volume Jump": recent_ev["peak_abn_volume"].round(1).astype(str) + "x",
                    }
                ),
                hide_index=True,
                width="stretch",
            )
    else:
        st.info("Macro impact studies will populate once the analytics job completes.")

    st.divider()

    # ---- Section 2: Who Moves First? 1-Second vs 1-Minute Co-Movement ----
    st.subheader("Who Reacts First? Bitcoin, Ethereum & Solana Sync")
    res_mode = st.radio(
        "Resolution",
        ["1-Second Precision (245 US Shocks)", "1-Minute Precision (Full 2017–2026 History)"],
        horizontal=True,
        label_visibility="collapsed",
        key="mns_q1_res",
    )

    if res_mode.startswith("1-Second"):
        lags_1s = list(db["event_studies_1s"].find({"study_type": "q1_1s_lag"}, {"_id": 0}))
        xcorrs_1s = list(db["event_studies_1s"].find({"study_type": "q1_1s_xcorr"}, {"_id": 0}))
        if lags_1s and xcorrs_1s:
            ldf1 = pd.DataFrame(lags_1s)
            xdf1 = pd.DataFrame(xcorrs_1s).sort_values(["follower", "lag_sec"])
            c1, c2 = st.columns([1.0, 1.3], gap="large")
            with c1:
                summary = (
                    ldf1.groupby("symbol", as_index=False)
                    .agg(
                        events=("event_key", "count"),
                        med_jump=("t_first_jump_sec", "median"),
                        med_qv=("t_first_qv_sec", "median"),
                        med_max_bps=("max_1s_bps_15s", "median"),
                    )
                )
                st.dataframe(
                    pd.DataFrame(
                        {
                            "Coin": summary["symbol"].map(coin_short),
                            "Releases Tested": summary["events"],
                            "Median Price Jump": summary["med_jump"].fillna(0).astype(int).astype(str) + "s",
                            "Median Volume Burst": summary["med_qv"].fillna(0).astype(int).astype(str) + "s",
                            "Peak 1s Move": summary["med_max_bps"].round(1).astype(str) + " bps",
                        }
                    ),
                    hide_index=True,
                    width="stretch",
                )
                st.caption(
                    "Measured on 1-second Binance candles (`2022–2026`): cross-asset correlation peaks sharply at "
                    "**lag = 0s**, showing arbitrage desks reprice BTC, ETH, and SOL simultaneously within < 1 second."
                )
            with c2:
                xdf1["Pair"] = xdf1["follower"].map(lambda f: f"BTC & {coin_short(f)}")
                fig_xc1 = px.line(
                    xdf1,
                    x="lag_sec",
                    y="ret_corr",
                    color="Pair",
                    markers=True,
                    labels={"lag_sec": "Second Offset (0 = Same Second)", "ret_corr": "1s Return Correlation", "Pair": ""},
                )
                fig_xc1.add_vline(x=0, line_dash="dash", line_color="#EF4444")
                apply_clean_layout(fig_xc1, title_text="Second-by-Second Return Alignment Around US Shocks", height=370)
                st.plotly_chart(fig_xc1, width="stretch")
        else:
            st.info("1-second resolution data will appear once q1_subsecond_job finishes.")
    else:
        lags = list(db["event_studies"].find({"study_type": "q1_lag_box"}, {"_id": 0}))
        xcorrs = list(db["event_studies"].find({"study_type": "q1_xcorr"}, {"_id": 0}))
        if lags and xcorrs:
            ldf = pd.DataFrame(lags)
            xdf = pd.DataFrame(xcorrs).sort_values(["follower", "lag_min"])
            c1, c2 = st.columns([1.0, 1.3], gap="large")
            with c1:
                summary = (
                    ldf.groupby("symbol", as_index=False)
                    .agg(
                        events=("event_key", "count"),
                        med_min=("t_first_vol", "median"),
                        avg_5m=("ret_5m_pct", lambda s: s.abs().mean()),
                    )
                )
                st.dataframe(
                    pd.DataFrame(
                        {
                            "Coin": summary["symbol"].map(coin_short),
                            "Announcements Studied": summary["events"],
                            "Median First Jump": summary["med_min"].fillna(0).astype(int).astype(str) + " min",
                            "Avg 5-Min Swing": summary["avg_5m"].round(2).astype(str) + "%",
                        }
                    ),
                    hide_index=True,
                    width="stretch",
                )
                st.caption("1-minute buckets pool sub-second reactions into minute 0; use 1-Second Precision above to inspect exact reaction speed.")
            with c2:
                xdf_view = xdf.copy()
                xdf_view["Pair"] = xdf_view["follower"].map(lambda f: f"BTC & {coin_short(f)}")
                fig_xc = px.line(
                    xdf_view,
                    x="lag_min",
                    y="ret_corr",
                    color="Pair",
                    markers=True,
                    labels={"lag_min": "Minute Offset (0 = Same Minute)", "ret_corr": "Move Alignment (Correlation)", "Pair": ""},
                )
                fig_xc.add_vline(x=0, line_dash="dash", line_color="#EF4444")
                apply_clean_layout(fig_xc, title_text="Minute-by-Minute Return Alignment With Bitcoin", height=370)
                st.plotly_chart(fig_xc, width="stretch")

    st.divider()

    # ---- Section 3: News Timing vs Volatility + Searchable Headlines ----
    st.subheader("Press Coverage Timing & Price Swings")
    qgroup = st.radio(
        "News Topic",
        ["crypto_reaction", "macro_anticipation"],
        horizontal=True,
        format_func=lambda g: "Crypto Press" if g == "crypto_reaction" else "Economy & Fed Press",
        label_visibility="collapsed",
        key="mns_qg",
    )
    q2_curves = list(
        db["event_studies"].find(
            {"study_type": "q2_curve", "symbol": symbol, "query_group": qgroup, "event_type": "ALL"},
            {"_id": 0},
        )
    )
    q2_xcorrs = list(
        db["event_studies"].find(
            {"study_type": "q2_xcorr", "symbol": symbol, "query_group": qgroup},
            {"_id": 0},
        )
    )

    if q2_curves and q2_xcorrs:
        q2df = pd.DataFrame(q2_curves).sort_values("rel_15m")
        fig_n = make_subplots(specs=[[{"secondary_y": True}]])
        fig_n.add_trace(
            go.Scatter(x=q2df["rel_15m"], y=q2df["mean_vol_ratio"], name="Price Swings", line=dict(color="#EF4444", width=2.2)),
            secondary_y=False,
        )
        fig_n.add_trace(
            go.Scatter(x=q2df["rel_15m"], y=q2df["mean_news_ratio"], name="Article Volume", line=dict(color="#3B82F6", width=2.2)),
            secondary_y=True,
        )
        fig_n.add_vline(x=0, line_dash="dash", line_color="#94A3B8")
        apply_clean_layout(
            fig_n,
            title_text="Do Headlines Come Before Or After Price Swings? (15-Minute Buckets)",
            height=400,
        )
        fig_n.update_xaxes(title_text="Minutes Relative to Release")
        fig_n.update_yaxes(title_text="Price Swing Multiplier", secondary_y=False)
        fig_n.update_yaxes(title_text="Article Count Multiplier", secondary_y=True)
        st.plotly_chart(fig_n, width="stretch")
        st.caption(
            "Methodological note: GDELT GKG timestamps reflect 15-minute processing batches (~15 min ingestion lag). "
            "Measured news peaks (+45m to +60m) include both journalistic reaction time and this batch processing delay."
        )

    search_q = st.text_input(
        "Search recent crypto & economy headlines",
        placeholder="Type bitcoin, inflation, fed, solana...",
    )
    arts = load_recent_articles(coin_filter="ALL", search_text=search_q, limit=15)
    if arts:
        for art in arts:
            title_safe = html.escape(art.get("title", "Market headline"))
            url_safe = html.escape(art.get("url", "#"))
            domain_safe = html.escape(art.get("domain", ""))
            age_txt = format_age(art.get("published_at"))
            pill = tone_pill(art.get("tone"), art.get("finbert_label"), art.get("finbert_score"))
            st.markdown(
                f'<div class="cp-news-item"><a href="{url_safe}" target="_blank" rel="noopener noreferrer">{title_safe}</a>'
                f'<span style="float:right;">{pill}</span>'
                f'<div style="font-size:0.78rem;color:#94A3B8;margin-top:4px;">{domain_safe} · {age_txt}</div></div>',
                unsafe_allow_html=True,
            )
    elif search_q.strip():
        st.info("No recent headlines matched your search.")
