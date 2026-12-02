"""Tab 1: Market Today — Simple Coin Health Cards, US Economy Snapshot, Live Chart & News."""
from __future__ import annotations

import html
from datetime import datetime, timedelta, timezone

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

from src.dashboard.shared import (
    ACTIVITY_UI,
    HEALTH_UI,
    VALUATION_UI,
    apply_clean_layout,
    available_symbols,
    coin_name,
    coin_short,
    format_age,
    get_db,
    load_macro_snapshot,
    load_recent_articles,
    pill_html,
    tone_pill,
    utc_now,
)

ALERT_LEVELS = ["high", "extreme"]


def _latest_anchor() -> datetime | None:
    doc = get_db().live_metrics.find_one({}, {"_id": 0, "window_end": 1}, sort=[("window_end", -1)])
    return doc["window_end"].replace(tzinfo=timezone.utc) if doc else None


def _load_latest_live(anchor: datetime) -> dict[str, dict]:
    pipeline = [
        {"$match": {"window_end": {"$gte": anchor - timedelta(hours=2)}}},
        {"$sort": {"window_end": -1}},
        {
            "$group": {
                "_id": "$symbol",
                "window_end": {"$first": "$window_end"},
                "close": {"$first": "$close"},
                "vol30": {"$first": "$vol30"},
                "z_vol": {"$first": "$z_vol"},
                "z_volume": {"$first": "$z_volume"},
                "level": {"$first": "$level"},
            }
        },
    ]
    return {r["_id"]: r for r in get_db().live_metrics.aggregate(pipeline)}


def _load_latest_regimes() -> dict[str, dict]:
    pipeline = [
        {"$sort": {"date": -1}},
        {
            "$group": {
                "_id": "$symbol",
                "date": {"$first": "$date"},
                "close": {"$first": "$close"},
                "ret_7d": {"$first": "$ret_7d"},
                "regime": {"$first": "$regime"},
                "market_health": {"$first": "$market_health"},
                "valuation_label": {"$first": "$valuation_label"},
                "price_pct_365d": {"$first": "$price_pct_365d"},
                "mayer_multiple": {"$first": "$mayer_multiple"},
            }
        },
    ]
    return {r["_id"]: r for r in get_db().market_regimes.aggregate(pipeline)}


def _load_odds_map() -> dict[tuple[str, str, str], dict]:
    rows = list(get_db().valuation_odds.find({}, {"_id": 0}))
    return {(r["symbol"], r["market_health"], r["valuation_label"]): r for r in rows}


def _load_history(anchor: datetime, hours: int, symbol: str | None = None) -> pd.DataFrame:
    q: dict = {"window_end": {"$gte": anchor - timedelta(hours=hours)}}
    if symbol:
        q["symbol"] = symbol
    rows = list(
        get_db().live_metrics.find(
            q, {"_id": 0, "symbol": 1, "window_end": 1, "close": 1, "z_vol": 1, "z_volume": 1, "level": 1}
        )
    )
    df = pd.DataFrame(rows)
    return df.sort_values(["symbol", "window_end"]) if not df.empty else df


def _load_24h_ago_prices(anchor: datetime) -> dict[str, float]:
    target = anchor - timedelta(hours=24)
    pipeline = [
        {"$match": {"open_time": {"$gte": target - timedelta(minutes=10), "$lte": target}}},
        {"$sort": {"open_time": -1}},
        {"$group": {"_id": "$symbol", "close": {"$first": "$close"}}},
    ]
    return {r["_id"]: float(r["close"]) for r in get_db().prix_crypto.aggregate(pipeline)}


def _catch_up_notice() -> str | None:
    doc = get_db().pipeline_status.find_one({"_id": "catch_up"})
    if not doc or doc.get("state") not in ("running", "published"):
        return None
    started = doc.get("started_at")
    if started:
        t = started if started.tzinfo else started.replace(tzinfo=timezone.utc)
        if utc_now() - t > timedelta(hours=2):
            return None
    target = int(doc.get("target") or 0)
    if target <= 0:
        return None
    return f"Catching up {target:,} missed 1-minute candles in the background..."


def render_overview() -> None:
    notice = _catch_up_notice()
    if notice:
        st.info(notice)
    symbols = available_symbols()
    anchor = _latest_anchor()
    live_map = _load_latest_live(anchor) if anchor else {}
    prev_24h_map = _load_24h_ago_prices(anchor) if anchor else {}
    reg_map = _load_latest_regimes()
    odds_map = _load_odds_map()

    # ---- 1. Coin Health Cards ----
    st.subheader("Market Health Today")
    st.caption("Plain-English summary of today's price trend, 1-year price zone, and live trading activity (informational only).")
    cols = st.columns(len(symbols))
    for col, sym in zip(cols, symbols):
        live = live_map.get(sym, {})
        reg = reg_map.get(sym, {})
        price = live.get("close") or reg.get("close")
        prev_24h = prev_24h_map.get(sym)
        ret24 = ((price - prev_24h) / prev_24h) if (price is not None and prev_24h) else None
        ret7 = reg.get("ret_7d")

        health_key = str(reg.get("market_health", "Neutral / Sideways"))
        h_label, h_desc, h_bg, h_fg = HEALTH_UI.get(
            health_key, (health_key, "", "#1E293B", "#CBD5E1")
        )
        val_key = str(reg.get("valuation_label", "Fair Value"))
        v_label, v_bg, v_fg = VALUATION_UI.get(val_key, (val_key, "#1E293B", "#CBD5E1"))
        act_key = str(live.get("level", "normal"))
        a_label, a_bg, a_fg = ACTIVITY_UI.get(act_key, ("Calm Trading", "#064E3B", "#6EE7B7"))

        odds = odds_map.get((sym, health_key, val_key))
        mayer = reg.get("mayer_multiple")
        if pd.notna(mayer):
            diff_200 = (mayer - 1.0) * 100.0
            dir_word = "above" if diff_200 >= 0 else "below"
            vs_200d = f"{abs(diff_200):.0f}% {dir_word} its 200-day average"
        else:
            vs_200d = ""

        if odds:
            n_indep = int(odds.get("n_indep_30d") or max(1, round(odds["n_days"] / 30)))
            ci_pts = int(round((odds.get("ci95_30d") or 0.0) * 100))
            win_pct = int(round(odds["win_rate_30d"] * 100))
            med_pct = odds["median_ret_30d"] * 100
            odds_line = (
                f"In <b>{n_indep}</b> past periods like today, price ended higher <b>{win_pct}%</b> "
                f"of the time after 1 month (typical move: {med_pct:+.1f}%, ±{ci_pts}% uncertainty)."
            )
        else:
            odds_line = ""

        perf_parts = []
        if ret24 is not None:
            c24 = "#4ADE80" if ret24 >= 0 else "#F87171"
            perf_parts.append(f'<span style="color:{c24};">{ret24 * 100:+.1f}% today</span>')
        if ret7 is not None:
            c7 = "#4ADE80" if ret7 >= 0 else "#F87171"
            perf_parts.append(f'<span style="color:{c7};">{ret7 * 100:+.1f}% this week</span>')
        ret_txt = (
            f'<div style="font-size:0.86rem;font-weight:600;margin-top:4px;">{" · ".join(perf_parts)}</div>'
            if perf_parts
            else ""
        )
        price_txt = f"${price:,.2f}" if price is not None else "—"

        with col:
            st.markdown(
                f"""
                <div class="cp-card">
                  <div class="cp-title">{coin_name(sym)}</div>
                  <div class="cp-price">{price_txt}</div>
                  {ret_txt}
                  <div style="margin-top:10px;">
                    {pill_html(h_label, h_bg, h_fg)}
                    {pill_html(v_label, v_bg, v_fg)}
                    {pill_html(a_label, a_bg, a_fg)}
                  </div>
                  <div class="cp-sub">{vs_200d}{" · " if vs_200d else ""}{h_desc}{"<br/>" + odds_line if odds_line else ""}</div>
                </div>
                """,
                unsafe_allow_html=True,
            )

    # ---- 2. US Economy Snapshot ----
    macro = load_macro_snapshot()
    last_ev = macro.get("last_event")
    vix = macro.get("vix")
    vix_hint = "Calm market" if (vix is not None and vix < 18) else ("High fear" if (vix is not None and vix >= 22) else "Moderate mood")
    ev_str = f"{last_ev['event_type']} ({last_ev['event_date']})" if last_ev else "n/a"
    ev_dir = str(last_ev.get("direction", "")).capitalize() if last_ev else ""

    mcols = st.columns(5)
    cards = [
        ("US Interest Rate", f"{macro['fed_rate']:.2f}%" if macro.get("fed_rate") is not None else "n/a", "Federal Reserve rate"),
        ("US Inflation (Yearly)", f"{macro['cpi_yoy']:.2f}%" if macro.get("cpi_yoy") is not None else "n/a", "Latest yearly consumer prices"),
        ("Market Fear Index (VIX)", f"{vix:.1f}" if vix is not None else "n/a", vix_hint),
        ("US Dollar Strength", f"{macro['dxy']:.1f}" if macro.get("dxy") is not None else "n/a", "Strong dollar often cools crypto"),
        ("Latest US Report", ev_str, f"Outcome: {ev_dir}" if ev_dir else "Economic calendar"),
    ]
    for mc, (title, val, sub) in zip(mcols, cards):
        mc.markdown(
            f'<div class="cp-macro-pill"><div class="cp-title">{title}</div>'
            f'<div style="font-size:1.25rem;font-weight:700;color:#F8FAFC;">{val}</div>'
            f'<div style="font-size:0.78rem;color:#94A3B8;margin-top:2px;">{sub}</div></div>',
            unsafe_allow_html=True,
        )

    st.markdown("<div style='height:18px;'></div>", unsafe_allow_html=True)

    # ---- 3. Live Price Chart + Latest News Split ----
    left, right = st.columns([1.55, 1.0], gap="large")

    with left:
        ctrl1, ctrl2 = st.columns([1.4, 1.0])
        selected = ctrl1.radio(
            "Coin",
            symbols,
            horizontal=True,
            format_func=coin_short,
            label_visibility="collapsed",
            key="ov_coin",
        )
        win_label = ctrl2.radio(
            "Window",
            ["6 Hours", "24 Hours", "48 Hours"],
            horizontal=True,
            label_visibility="collapsed",
            key="ov_win",
        )
        hours = int(win_label.split()[0])

        if anchor is None:
            st.info("Waiting for live streaming data...")
        else:
            hist = _load_history(anchor, hours, selected)
            if hist.empty:
                st.info(f"No intraday points in the last {hours} hours for {coin_name(selected)}.")
            else:
                fig = make_subplots(
                    rows=2,
                    cols=1,
                    shared_xaxes=True,
                    row_heights=[0.60, 0.40],
                    vertical_spacing=0.16,
                    subplot_titles=(
                        f"{coin_name(selected)} Live Price",
                        "How Busy Is Trading Right Now? (0 = normal, 2+ = unusual)",
                    ),
                )
                fig.add_trace(
                    go.Scatter(x=hist["window_end"], y=hist["close"], name="Price (USD)", mode="lines", line=dict(color="#3B82F6", width=2.2)),
                    row=1, col=1,
                )
                fig.add_trace(
                    go.Scatter(x=hist["window_end"], y=hist["z_vol"], name="Price Swings", mode="lines", line=dict(color="#F59E0B", width=1.6)),
                    row=2, col=1,
                )
                fig.add_trace(
                    go.Scatter(x=hist["window_end"], y=hist["z_volume"], name="Trading Volume", mode="lines", line=dict(color="#10B981", width=1.6)),
                    row=2, col=1,
                )
                fig.add_hline(y=2, line_dash="dash", line_color="#EF4444", row=2, col=1, annotation_text="Unusual Spike")
                apply_clean_layout(fig, height=470, show_legend=True, bottom_legend=True)
                fig.update_layout(margin=dict(l=14, r=14, t=48, b=72))
                fig.update_annotations(yshift=6)
                fig.update_yaxes(title_text="Price ($)", row=1, col=1)
                fig.update_yaxes(title_text="vs Normal", row=2, col=1)
                st.plotly_chart(fig, width="stretch")

            all_hist = _load_history(anchor, 24)
            if not all_hist.empty:
                all_hist = all_hist.copy()
                all_hist["is_alert"] = all_hist["level"].isin(ALERT_LEVELS)
                all_hist["prev_alert"] = all_hist.groupby("symbol")["is_alert"].shift(fill_value=False)
                spikes = all_hist[all_hist["is_alert"] & ~all_hist["prev_alert"]].sort_values("window_end", ascending=False)
                if spikes.empty:
                    st.caption("Trading has been calm across BTC, ETH, and SOL over the last 24 hours — no unusual spikes detected.")
                else:
                    st.markdown("**Recent Sudden Activity Spikes (Last 24h)**")
                    show_sp = pd.DataFrame(
                        {
                            "Time (UTC)": spikes["window_end"].dt.strftime("%Y-%m-%d %H:%M"),
                            "Coin": spikes["symbol"].map(coin_short),
                            "Spike Level": spikes["level"].map(lambda x: "Major Spike" if x == "extreme" else "Busy"),
                            "Price ($)": spikes["close"].round(2),
                        }
                    ).head(8)
                    st.dataframe(show_sp, hide_index=True, width="stretch")

    with right:
        st.markdown("**Latest News & AI Headline Mood**")
        news_filter_label = st.radio(
            "Filter News",
            ["All", "BTC", "ETH", "SOL", "Economy"],
            horizontal=True,
            label_visibility="collapsed",
            key="ov_news_filter",
        )
        filter_map = {"All": "ALL", "BTC": "BTCUSDT", "ETH": "ETHUSDT", "SOL": "SOLUSDT", "Economy": "MACRO"}
        articles = load_recent_articles(coin_filter=filter_map[news_filter_label], limit=10)
        if not articles:
            st.info("News headlines are populating in the background — check back shortly.")
        else:
            for art in articles:
                title_safe = html.escape(art.get("title", "Market article"))
                url_safe = html.escape(art.get("url", "#"))
                domain_safe = html.escape(art.get("domain", ""))
                age_txt = format_age(art.get("published_at"))
                tags = [c.replace("USDT", "") for c in art.get("coins", []) if c][:2]
                tag_txt = " · ".join(tags) if tags else art.get("category", "News").title()
                pill = tone_pill(art.get("tone"), art.get("finbert_label"), art.get("finbert_score"))
                st.markdown(
                    f"""
                    <div class="cp-news-item">
                      <div><a href="{url_safe}" target="_blank" rel="noopener noreferrer">{title_safe}</a></div>
                      <div style="margin-top:6px;font-size:0.78rem;color:#94A3B8;display:flex;align-items:center;justify-content:space-between;">
                        <span>{domain_safe} · {tag_txt} · {age_txt}</span>
                        <span>{pill}</span>
                      </div>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )
