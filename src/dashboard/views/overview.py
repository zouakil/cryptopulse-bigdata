"""Onglet 1 : Vue d'ensemble du marché — Santé des cryptos, macro US, graphique en direct et actualités."""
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

EVENT_SHORT_FR = {
    "CPI": "Inflation IPC",
    "PCE": "Inflation PCE",
    "PPI": "Prix producteurs",
    "NFP": "Emploi US",
    "FOMC": "Décision Fed",
}

OUTCOME_FR = {
    "hot": "Plus élevée que prévu",
    "cool": "Moins élevée que prévu",
    "hold": "Taux maintenu",
    "cut": "Baisse des taux",
    "hike": "Hausse des taux",
    "release": "Publication officielle",
}

CAT_FR = {
    "news": "Crypto",
    "crypto": "Crypto",
    "macro": "Économie",
}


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
    return f"Rattrapage en arrière-plan de {target:,} bougies d'1 minute manquées..."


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

    # ---- 1. Cartes de santé des cryptos ----
    st.subheader("Santé du marché aujourd'hui")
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
        a_label, a_bg, a_fg = ACTIVITY_UI.get(act_key, ("Activité calme", "#064E3B", "#6EE7B7"))

        odds = odds_map.get((sym, health_key, val_key))
        mayer = reg.get("mayer_multiple")
        vs_200d = f"{(mayer - 1.0) * 100:+.0f}% vs moy. 200 j" if pd.notna(mayer) else ""
        odds_line = (
            f"Dans des situations passées comparables, le cours était plus haut <b>{odds['win_rate_30d'] * 100:.0f}%</b> "
            f"du temps après 30 jours (évolution médiane : {odds['median_ret_30d'] * 100:+.1f}%)."
            if odds
            else h_desc
        )
        perf_parts = []
        if ret24 is not None:
            c24 = "#4ADE80" if ret24 >= 0 else "#F87171"
            perf_parts.append(f'<span style="color:{c24};">{ret24 * 100:+.1f}% 24h</span>')
        if ret7 is not None:
            c7 = "#4ADE80" if ret7 >= 0 else "#F87171"
            perf_parts.append(f'<span style="color:{c7};">{ret7 * 100:+.1f}% 7j</span>')
        ret_txt = (
            f'<span style="font-size:0.86rem;font-weight:600;margin-left:8px;">{" · ".join(perf_parts)}</span>'
            if perf_parts
            else ""
        )
        price_txt = f"${price:,.2f}" if price is not None else "—"

        with col:
            st.markdown(
                f"""
                <div class="cp-card">
                  <div class="cp-title">{coin_name(sym)}</div>
                  <div class="cp-price">{price_txt}{ret_txt}</div>
                  <div style="margin-top:10px;">
                    {pill_html(h_label, h_bg, h_fg)}
                    {pill_html(v_label, v_bg, v_fg)}
                    {pill_html(a_label, a_bg, a_fg)}
                  </div>
                  <div class="cp-sub">{vs_200d}{" · " if vs_200d else ""}{h_desc}<br/>{odds_line}</div>
                </div>
                """,
                unsafe_allow_html=True,
            )

    # ---- 2. Repères économiques américains ----
    macro = load_macro_snapshot()
    last_ev = macro.get("last_event")
    vix = macro.get("vix")
    vix_hint = (
        "Marché serein"
        if (vix is not None and vix < 18)
        else ("Nervosité élevée" if (vix is not None and vix >= 22) else "Climat modéré")
    )
    if last_ev:
        ev_type = EVENT_SHORT_FR.get(last_ev.get("event_type", ""), last_ev.get("event_type", ""))
        ev_str = f"{ev_type} ({last_ev['event_date']})"
        raw_dir = str(last_ev.get("direction", "")).lower()
        ev_dir = OUTCOME_FR.get(raw_dir, raw_dir.capitalize())
    else:
        ev_str = "n/d"
        ev_dir = ""

    mcols = st.columns(5)
    cards = [
        ("Taux directeur US", f"{macro['fed_rate']:.2f}%" if macro.get("fed_rate") is not None else "n/d", "Plafond cible de la Fed"),
        ("Inflation US (IPC 1 an)", f"{macro['cpi_yoy']:.2f}%" if macro.get("cpi_yoy") is not None else "n/d", "Dernier rythme annuel des prix"),
        ("Indice de peur (VIX)", f"{vix:.1f}" if vix is not None else "n/d", vix_hint),
        ("Force du Dollar (DXY)", f"{macro['dxy']:.1f}" if macro.get("dxy") is not None else "n/d", "Un dollar fort freine souvent la crypto"),
        ("Dernière annonce US", ev_str, f"Résultat : {ev_dir}" if ev_dir else "Calendrier économique US"),
    ]
    for mc, (title, val, sub) in zip(mcols, cards):
        mc.markdown(
            f'<div class="cp-macro-pill"><div class="cp-title">{title}</div>'
            f'<div style="font-size:1.25rem;font-weight:700;color:#F8FAFC;">{val}</div>'
            f'<div style="font-size:0.78rem;color:#94A3B8;margin-top:2px;">{sub}</div></div>',
            unsafe_allow_html=True,
        )

    st.markdown("<div style='height:18px;'></div>", unsafe_allow_html=True)

    # ---- 3. Graphique temps réel + Fil d'actualité ----
    left, right = st.columns([1.55, 1.0], gap="large")

    with left:
        ctrl1, ctrl2 = st.columns([1.4, 1.0])
        selected = ctrl1.radio(
            "Crypto",
            symbols,
            horizontal=True,
            format_func=coin_short,
            label_visibility="collapsed",
            key="ov_coin",
        )
        win_label = ctrl2.radio(
            "Fenêtre",
            ["6 heures", "24 heures", "48 heures"],
            horizontal=True,
            label_visibility="collapsed",
            key="ov_win",
        )
        hours = int(win_label.split()[0])

        if anchor is None:
            st.info("En attente des données en direct...")
        else:
            hist = _load_history(anchor, hours, selected)
            if hist.empty:
                st.info(f"Aucune donnée intrajournalière sur les dernières {hours} h pour {coin_name(selected)}.")
            else:
                fig = make_subplots(
                    rows=2,
                    cols=1,
                    shared_xaxes=True,
                    row_heights=[0.60, 0.40],
                    vertical_spacing=0.16,
                    subplot_titles=(
                        f"Cours {coin_name(selected)} (USDT)",
                        "Activité du marché par rapport à la normale (z-score)",
                    ),
                )
                fig.add_trace(
                    go.Scatter(x=hist["window_end"], y=hist["close"], name="Cours", mode="lines", line=dict(color="#3B82F6", width=2.2)),
                    row=1, col=1,
                )
                fig.add_trace(
                    go.Scatter(x=hist["window_end"], y=hist["z_vol"], name="Ampleur des variations", mode="lines", line=dict(color="#F59E0B", width=1.6)),
                    row=2, col=1,
                )
                fig.add_trace(
                    go.Scatter(x=hist["window_end"], y=hist["z_volume"], name="Pic de volume", mode="lines", line=dict(color="#10B981", width=1.6)),
                    row=2, col=1,
                )
                fig.add_hline(y=2, line_dash="dash", line_color="#EF4444", row=2, col=1, annotation_text="Seuil d'activité inhabituelle")
                apply_clean_layout(fig, height=470, show_legend=True, bottom_legend=True)
                fig.update_layout(margin=dict(l=14, r=14, t=48, b=72))
                fig.update_annotations(yshift=6)
                fig.update_yaxes(title_text="USDT", row=1, col=1)
                fig.update_yaxes(title_text="Écart", row=2, col=1)
                st.plotly_chart(fig, width="stretch")

            all_hist = _load_history(anchor, 24)
            if not all_hist.empty:
                all_hist = all_hist.copy()
                all_hist["is_alert"] = all_hist["level"].isin(ALERT_LEVELS)
                all_hist["prev_alert"] = all_hist.groupby("symbol")["is_alert"].shift(fill_value=False)
                spikes = all_hist[all_hist["is_alert"] & ~all_hist["prev_alert"]].sort_values("window_end", ascending=False)
                if spikes.empty:
                    st.caption("Aucun pic de volatilité inhabituel détecté sur BTC, ETH ou SOL au cours des dernières 24 heures.")
                else:
                    st.markdown("**Pics d'activité inhabituels récents (24 h)**")
                    show_sp = pd.DataFrame(
                        {
                            "Heure (UTC)": spikes["window_end"].dt.strftime("%Y-%m-%d %H:%M"),
                            "Crypto": spikes["symbol"].map(coin_short),
                            "Intensité": spikes["level"].map(lambda x: "Pic majeur" if x == "extreme" else "Activité élevée"),
                            "Prix (USDT)": spikes["close"].round(2),
                        }
                    ).head(8)
                    st.dataframe(show_sp, hide_index=True, width="stretch")

    with right:
        st.markdown("**Dernières actualités & climat médiatique**")
        news_filter_label = st.radio(
            "Filtrer les actus",
            ["Toutes", "BTC", "ETH", "SOL", "Économie"],
            horizontal=True,
            label_visibility="collapsed",
            key="ov_news_filter",
        )
        filter_map = {"Toutes": "ALL", "BTC": "BTCUSDT", "ETH": "ETHUSDT", "SOL": "SOLUSDT", "Économie": "MACRO"}
        articles = load_recent_articles(coin_filter=filter_map[news_filter_label], limit=10)
        if not articles:
            st.info("Les actualités sont en cours de collecte en arrière-plan — revenez dans quelques instants.")
        else:
            for art in articles:
                title_safe = html.escape(art.get("title", "Article de marché"))
                url_safe = html.escape(art.get("url", "#"))
                domain_safe = html.escape(art.get("domain", ""))
                age_txt = format_age(art.get("published_at"))
                tags = [c.replace("USDT", "") for c in art.get("coins", []) if c][:2]
                cat_raw = str(art.get("category", "news")).lower()
                tag_txt = " · ".join(tags) if tags else CAT_FR.get(cat_raw, cat_raw.title())
                st.markdown(
                    f"""
                    <div class="cp-news-item">
                      <div><a href="{url_safe}" target="_blank" rel="noopener noreferrer">{title_safe}</a></div>
                      <div style="margin-top:6px;font-size:0.78rem;color:#94A3B8;display:flex;align-items:center;justify-content:space-between;">
                        <span>{domain_safe} · {tag_txt} · {age_txt}</span>
                        <span>{tone_pill(art.get("tone"))}</span>
                      </div>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )
