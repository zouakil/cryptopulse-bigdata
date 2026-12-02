"""Tab 3: Simple Economy Impact, Coin Reaction Speed (BTC/ETH/SOL) & News Timing."""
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
    "PCE": "Spending Inflation (PCE)",
    "PPI": "Producer Prices (PPI)",
    "NFP": "US Jobs Report (NFP)",
    "FOMC": "Fed Interest Rate Decision",
    "CTRL": "Regular Days (No News)",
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
    st.subheader("1. How US Economic Announcements Move Crypto")
    st.caption("Compares trading volume and sudden price jumps on big US announcement days vs quiet normal days.")
    curves = list(db["event_studies"].find({"study_type": "q3_curve", "symbol": symbol, "regime": regime_opt}, {"_id": 0}))
    boxes = list(db["event_studies"].find({"study_type": "q3_box", "symbol": symbol}, {"_id": 0}))

    if curves and boxes:
        cdf = pd.DataFrame(curves).sort_values(["event_type", "rel_min"])
        cdf["Announcement Type"] = cdf["event_type"].map(lambda k: EVENT_NAMES.get(k, k))
        bdf = pd.DataFrame(boxes)
        bdf_view = bdf if regime_opt == "ALL" else bdf[bdf["regime"] == regime_opt]
        bdf_view = bdf_view.copy()
        bdf_view["Announcement Type"] = bdf_view["event_type"].map(lambda k: EVENT_NAMES.get(k, k))

        cpi_med = bdf_view[bdf_view["event_type"] == "CPI"]["peak_abn_volume"].median()
        ctrl_med = bdf_view[bdf_view["event_type"] == "CTRL"]["peak_abn_volume"].median()
        if pd.notna(cpi_med) and pd.notna(ctrl_med) and ctrl_med > 0:
            st.info(
                f"When US Inflation (CPI) comes out, **{coin_short(symbol)}** trading volume typically jumps "
                f"**{cpi_med:.1f}x higher than normal** right at release time (vs **{ctrl_med:.1f}x** on ordinary days)."
            )

        e1, e2 = st.columns(2, gap="large")
        with e1:
            fig_qv = px.line(
                cdf,
                x="rel_min",
                y="med_abn_volume",
                color="Announcement Type",
                labels={
                    "rel_min": "Minutes Before / After Announcement (0 = Release)",
                    "med_abn_volume": "Trading Volume (1 = normal)",
                    "Announcement Type": "",
                },
            )
            fig_qv.add_vline(x=0, line_dash="dash", line_color="#EF4444", annotation_text="Announcement")
            apply_clean_layout(fig_qv, title_text="Trading Volume Before & After US Announcements", height=420)
            st.plotly_chart(fig_qv, width="stretch")

        with e2:
            shocks_only = bdf[bdf["event_type"] != "CTRL"].copy()
            shocks_only["Announcement Type"] = shocks_only["event_type"].map(lambda k: EVENT_NAMES.get(k, k))
            shocks_only["peak_jump_pct"] = shocks_only["peak_abs_ret_bps"] / 100.0
            fig_box = px.box(
                shocks_only,
                x="Announcement Type",
                y="peak_jump_pct",
                color="regime",
                labels={"peak_jump_pct": "Biggest 1-Minute Jump (%)", "Announcement Type": "", "regime": ""},
            )
            apply_clean_layout(fig_box, title_text="Size of Instant Price Jump: Bull vs Bear Markets (%)", height=420)
            st.plotly_chart(fig_box, width="stretch")

        with st.expander("See Recent US Announcements & Price Reactions"):
            recent_ev = bdf[bdf["event_type"] != "CTRL"].sort_values("event_date", ascending=False).head(20)
            st.dataframe(
                pd.DataFrame(
                    {
                        "Date": recent_ev["event_date"],
                        "US Report": recent_ev["event_type"].map(lambda k: EVENT_NAMES.get(k, k)),
                        "Market Cycle": recent_ev["regime"],
                        "Result": recent_ev["direction"].str.capitalize(),
                        "30-Min Coin Move (%)": recent_ev["ret_30m_pct"].round(2),
                        "Volume Spike": recent_ev["peak_abn_volume"].round(1).astype(str) + "x",
                    }
                ),
                hide_index=True,
                width="stretch",
            )
    else:
        st.info("Announcement studies will populate once the analytics job completes.")

    st.divider()

    # ---- Section 2: Who Moves First? BTC vs ETH vs SOL ----
    st.subheader("2. Which Coin Reacts First? (BTC vs ETH vs SOL)")
    res_mode = st.radio(
        "Resolution",
        ["Second-by-Second Zoom (245 US Reports)", "Minute-by-Minute History (2017–2026)"],
        horizontal=True,
        label_visibility="collapsed",
        key="mns_q1_res",
    )

    if res_mode.startswith("Second-by-Second"):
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
                        med_max_pct=("max_1s_bps_15s", lambda s: s.median() / 100.0),
                    )
                )
                st.dataframe(
                    pd.DataFrame(
                        {
                            "Coin": summary["symbol"].map(coin_short),
                            "Reports Studied": summary["events"],
                            "First Price Jump": summary["med_jump"].fillna(0).astype(int).astype(str) + " sec",
                            "Volume Burst": summary["med_qv"].fillna(0).astype(int).astype(str) + " sec",
                            "Typical 1s Jump": summary["med_max_pct"].round(2).astype(str) + "%",
                        }
                    ),
                    hide_index=True,
                    width="stretch",
                )
                st.caption(
                    "**Takeaway:** Automated trading hits Bitcoin, Ethereum, and Solana **at the exact same second (0–1s)**. "
                    "None waits for the others."
                )
            with c2:
                xdf1["Pair"] = xdf1["follower"].map(lambda f: f"BTC & {coin_short(f)}")
                fig_xc1 = px.line(
                    xdf1,
                    x="lag_sec",
                    y="ret_corr",
                    color="Pair",
                    markers=True,
                    labels={
                        "lag_sec": "Seconds Apart (Peak at 0 = Exact Same Second)",
                        "ret_corr": "How Closely They Move Together",
                        "Pair": "",
                    },
                )
                fig_xc1.add_vline(x=0, line_dash="dash", line_color="#EF4444")
                apply_clean_layout(fig_xc1, title_text="Do ETH & SOL Follow Bitcoin, Or Move Together at Second 0?", height=370)
                st.plotly_chart(fig_xc1, width="stretch")
        else:
            st.info("Second-by-second data will appear once the sub-second study completes.")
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
                            "Reports Studied": summary["events"],
                            "First Reaction": summary["med_min"].fillna(0).astype(int).astype(str) + " min",
                            "Avg 5-Min Move": summary["avg_5m"].round(2).astype(str) + "%",
                        }
                    ),
                    hide_index=True,
                    width="stretch",
                )
                st.caption("Switch to Second-by-Second Zoom above to see sub-minute reaction timing down to 1 second.")
            with c2:
                xdf_view = xdf.copy()
                xdf_view["Pair"] = xdf_view["follower"].map(lambda f: f"BTC & {coin_short(f)}")
                fig_xc = px.line(
                    xdf_view,
                    x="lag_min",
                    y="ret_corr",
                    color="Pair",
                    markers=True,
                    labels={
                        "lag_min": "Minutes Apart (0 = Same Minute)",
                        "ret_corr": "How Closely They Move Together",
                        "Pair": "",
                    },
                )
                fig_xc.add_vline(x=0, line_dash="dash", line_color="#EF4444")
                apply_clean_layout(fig_xc, title_text="Minute-by-Minute Alignment With Bitcoin", height=370)
                st.plotly_chart(fig_xc, width="stretch")

    st.divider()

    # ---- Section 3: News Timing vs Volatility + Searchable Headlines ----
    st.subheader("3. Do News Articles Come Before or After Price Moves?")
    qgroup = st.radio(
        "News Topic",
        ["crypto_reaction", "macro_anticipation"],
        horizontal=True,
        format_func=lambda g: "Crypto News" if g == "crypto_reaction" else "Economy & Fed News",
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
            go.Scatter(x=q2df["rel_15m"], y=q2df["mean_news_ratio"], name="News Volume", line=dict(color="#3B82F6", width=2.2)),
            secondary_y=True,
        )
        fig_n.add_vline(x=0, line_dash="dash", line_color="#94A3B8")
        apply_clean_layout(
            fig_n,
            title_text="Price Swings (Red) vs News Article Spikes (Blue) Around Releases",
            height=400,
        )
        fig_n.update_xaxes(title_text="Minutes From Announcement (0 = Release)")
        fig_n.update_yaxes(title_text="Price Swing vs Normal", secondary_y=False)
        fig_n.update_yaxes(title_text="News Count vs Normal", secondary_y=True)
        st.plotly_chart(fig_n, width="stretch")
        st.caption(
            "**Takeaway:** Prices jump right at `0`, while news articles peak **~45–60 minutes later** "
            "(reflecting both journalists writing after moves happen and GDELT's ~15-minute feed processing delay)."
        )

    search_q = st.text_input(
        "Search recent headlines",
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
