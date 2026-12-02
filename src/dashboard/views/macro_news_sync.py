"""Onglet 3 : Annonces économiques US, médias et mouvements coordonnés entre cryptos."""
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

EVENT_NAMES_FR = {
    "CPI": "Inflation (IPC)",
    "PCE": "Inflation cœur (PCE)",
    "PPI": "Prix producteurs (IPP)",
    "NFP": "Emploi américain (NFP)",
    "FOMC": "Taux de la Fed (FOMC)",
    "CTRL": "Jours ordinaires (sans annonce)",
}

REGIME_FR = {
    "Bull": "Marché haussier",
    "Bear": "Marché baissier",
    "Sideways": "Marché calme",
}

OUTCOME_FR = {
    "hot": "Plus élevée que prévu",
    "cool": "Moins élevée que prévu",
    "hold": "Taux maintenu",
    "cut": "Baisse des taux",
    "hike": "Hausse des taux",
    "release": "Publication",
}


def render_macro_news_sync() -> None:
    db = get_db()
    symbols = available_symbols()

    top_c1, top_c2 = st.columns([1.5, 1.0])
    symbol = top_c1.radio(
        "Crypto étudiée",
        symbols,
        horizontal=True,
        format_func=coin_name,
        label_visibility="collapsed",
        key="mns_coin",
    )
    regime_opt = top_c2.radio(
        "Cycle",
        ["ALL", "Bull", "Bear", "Sideways"],
        horizontal=True,
        format_func=lambda r: "Tous les cycles" if r == "ALL" else REGIME_FR.get(r, r),
        label_visibility="collapsed",
        key="mns_reg",
    )

    # ---- Section 1 : Impact des annonces économiques américaines ----
    st.subheader("Comment les annonces économiques américaines font bouger la crypto")
    curves = list(db["event_studies"].find({"study_type": "q3_curve", "symbol": symbol, "regime": regime_opt}, {"_id": 0}))
    boxes = list(db["event_studies"].find({"study_type": "q3_box", "symbol": symbol}, {"_id": 0}))

    if curves and boxes:
        cdf = pd.DataFrame(curves).sort_values(["event_type", "rel_min"])
        cdf["Type d'annonce"] = cdf["event_type"].map(lambda k: EVENT_NAMES_FR.get(k, k))
        bdf = pd.DataFrame(boxes)
        bdf_view = bdf if regime_opt == "ALL" else bdf[bdf["regime"] == regime_opt]
        bdf_view = bdf_view.copy()
        bdf_view["Type d'annonce"] = bdf_view["event_type"].map(lambda k: EVENT_NAMES_FR.get(k, k))

        cpi_med = bdf_view[bdf_view["event_type"] == "CPI"]["peak_abn_volume"].median()
        ctrl_med = bdf_view[bdf_view["event_type"] == "CTRL"]["peak_abn_volume"].median()
        if pd.notna(cpi_med) and pd.notna(ctrl_med) and ctrl_med > 0:
            st.info(
                f"À la minute même des annonces américaines, le volume d'échanges sur **{coin_short(symbol)}** "
                f"est multiplié en médiane par **{cpi_med:.1f}x** les jours d'Inflation (IPC), contre "
                f"**{ctrl_med:.1f}x** les jours ordinaires."
            )

        e1, e2 = st.columns(2, gap="large")
        with e1:
            fig_qv = px.line(
                cdf,
                x="rel_min",
                y="med_abn_volume",
                color="Type d'annonce",
                labels={
                    "rel_min": "Minutes avant / après l'annonce",
                    "med_abn_volume": "Volume vs normale (x)",
                    "Type d'annonce": "",
                },
            )
            fig_qv.add_vline(x=0, line_dash="dash", line_color="#EF4444", annotation_text="Heure de l'annonce")
            apply_clean_layout(fig_qv, title_text="Volume d'échanges avant et après l'annonce US", height=420)
            st.plotly_chart(fig_qv, width="stretch")

        with e2:
            shocks_only = bdf[bdf["event_type"] != "CTRL"].copy()
            shocks_only["Type d'annonce"] = shocks_only["event_type"].map(lambda k: EVENT_NAMES_FR.get(k, k))
            shocks_only["Cycle de marché"] = shocks_only["regime"].map(lambda r: REGIME_FR.get(r, r))
            fig_box = px.box(
                shocks_only,
                x="Type d'annonce",
                y="peak_abs_ret_bps",
                color="Cycle de marché",
                labels={
                    "peak_abs_ret_bps": "Pic de variation en 1 min (bps)",
                    "Type d'annonce": "",
                    "Cycle de marché": "",
                },
            )
            apply_clean_layout(fig_box, title_text="Amplitude de réaction : marché haussier vs baissier", height=420)
            st.plotly_chart(fig_box, width="stretch")

        with st.expander("Dernières publications américaines et mouvements crypto associés"):
            recent_ev = bdf[bdf["event_type"] != "CTRL"].sort_values("event_date", ascending=False).head(20)
            st.dataframe(
                pd.DataFrame(
                    {
                        "Date": recent_ev["event_date"],
                        "Publication": recent_ev["event_type"].map(lambda k: EVENT_NAMES_FR.get(k, k)),
                        "Cycle": recent_ev["regime"].map(lambda r: REGIME_FR.get(r, r)),
                        "Résultat": recent_ev["direction"].map(lambda d: OUTCOME_FR.get(str(d).lower(), str(d).capitalize())),
                        "Variation 30 min (%)": recent_ev["ret_30m_pct"].round(2),
                        "Pic de volume": recent_ev["peak_abn_volume"].round(1).astype(str) + "x",
                    }
                ),
                hide_index=True,
                width="stretch",
            )
    else:
        st.info("Les études d'impact économique seront affichées dès la fin du calcul analytique.")

    st.divider()

    # ---- Section 2 : Synchronisation entre cryptos ----
    st.subheader("Ethereum et Solana suivent-ils Bitcoin ?")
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
                        "Crypto": summary["symbol"].map(coin_short),
                        "Annonces analysées": summary["events"],
                        "Premier sursaut médian": summary["med_min"].fillna(0).astype(int).astype(str) + " min",
                        "Mouvement moyen (5 min)": summary["avg_5m"].round(2).astype(str) + "%",
                    }
                ),
                hide_index=True,
                width="stretch",
            )
            st.caption("Lors des grandes annonces américaines, Bitcoin, Ethereum et Solana réagissent quasi simultanément dès les 0 à 1 premières minutes.")

        with c2:
            xdf_view = xdf.copy()
            xdf_view["Paire"] = xdf_view["follower"].map(lambda f: f"BTC & {coin_short(f)}")
            fig_xc = px.line(
                xdf_view,
                x="lag_min",
                y="ret_corr",
                color="Paire",
                markers=True,
                labels={
                    "lag_min": "Décalage en minutes (0 = même minute)",
                    "ret_corr": "Degré de synchronisation",
                    "Paire": "",
                },
            )
            fig_xc.add_vline(x=0, line_dash="dash", line_color="#EF4444")
            apply_clean_layout(fig_xc, title_text="Alignement minute par minute d'ETH et SOL avec Bitcoin", height=370)
            st.plotly_chart(fig_xc, width="stretch")

    st.divider()

    # ---- Section 3 : Médias vs Volatilité + Moteur de recherche d'actualités ----
    st.subheader("Actualités médiatiques et nervosité des prix")
    qgroup = st.radio(
        "Catégorie de presse",
        ["crypto_reaction", "macro_anticipation"],
        horizontal=True,
        format_func=lambda g: "Presse crypto" if g == "crypto_reaction" else "Presse économie & Fed",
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
            go.Scatter(x=q2df["rel_15m"], y=q2df["mean_vol_ratio"], name="Mouvements de prix", line=dict(color="#EF4444", width=2.2)),
            secondary_y=False,
        )
        fig_n.add_trace(
            go.Scatter(x=q2df["rel_15m"], y=q2df["mean_news_ratio"], name="Volume d'articles", line=dict(color="#3B82F6", width=2.2)),
            secondary_y=True,
        )
        fig_n.add_vline(x=0, line_dash="dash", line_color="#94A3B8")
        apply_clean_layout(
            fig_n,
            title_text="Les articles arrivent-ils avant ou après les mouvements de prix ? (paliers de 15 min)",
            height=390,
        )
        fig_n.update_xaxes(title_text="Minutes par rapport au pic d'actualité")
        fig_n.update_yaxes(title_text="Multiplicateur de volatilité", secondary_y=False)
        fig_n.update_yaxes(title_text="Multiplicateur d'articles", secondary_y=True)
        st.plotly_chart(fig_n, width="stretch")

    # Recherche dans les titres d'actualités
    search_q = st.text_input(
        "Rechercher dans les actualités crypto et économiques récentes",
        placeholder="Ex : bitcoin, inflation, fed, solana...",
    )
    arts = load_recent_articles(coin_filter="ALL", search_text=search_q, limit=15)
    if arts:
        for art in arts:
            title_safe = html.escape(art.get("title", "Actualité du marché"))
            url_safe = html.escape(art.get("url", "#"))
            domain_safe = html.escape(art.get("domain", ""))
            age_txt = format_age(art.get("published_at"))
            st.markdown(
                f'<div class="cp-news-item"><a href="{url_safe}" target="_blank" rel="noopener noreferrer">{title_safe}</a>'
                f'<span style="float:right;">{tone_pill(art.get("tone"))}</span>'
                f'<div style="font-size:0.78rem;color:#94A3B8;margin-top:4px;">{domain_safe} · {age_txt}</div></div>',
                unsafe_allow_html=True,
            )
    elif search_q.strip():
        st.info("Aucun titre récent ne correspond à votre recherche.")
