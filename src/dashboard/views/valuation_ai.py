"""Onglet 2 : Valeur de long terme, prévisions IA et matrice de confusion (Prédictions vs Réalité)."""
from __future__ import annotations

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from src.dashboard.shared import (
    FEATURE_LABELS,
    HEALTH_UI,
    VALUATION_UI,
    apply_clean_layout,
    available_symbols,
    coin_name,
    coin_short,
    get_db,
)


def _plot_fan(doc: dict, title: str, y_label: str) -> go.Figure:
    hist = pd.DataFrame(doc["history_tail"])
    fc = pd.DataFrame(doc["forecast_points"])
    fig = go.Figure()
    fig.add_trace(
        go.Scatter(x=hist["timestamp"], y=hist["actual"], name="Cours récent", line=dict(color="#94A3B8", width=2))
    )
    fig.add_trace(go.Scatter(x=fc["timestamp"], y=fc["p90"], name="Borne haute", line=dict(width=0), showlegend=False))
    fig.add_trace(
        go.Scatter(
            x=fc["timestamp"],
            y=fc["p10"],
            name="Zone probable (80 %)",
            fill="tonexty",
            fillcolor="rgba(59, 130, 246, 0.22)",
            line=dict(width=0),
        )
    )
    fig.add_trace(
        go.Scatter(x=fc["timestamp"], y=fc["p50"], name="Trajectoire médiane", line=dict(color="#3B82F6", dash="dash", width=2.4))
    )
    apply_clean_layout(fig, title_text=title, height=390)
    fig.update_yaxes(title_text=y_label)
    return fig


def _plot_confusion_matrix(cm: dict, target_key: str, model_label: str) -> go.Figure:
    tn = int(cm.get("tn", 0))
    fp = int(cm.get("fp", 0))
    fn = int(cm.get("fn", 0))
    tp = int(cm.get("tp", 0))
    tot = max(1, tn + fp + fn + tp)

    if target_key == "stress":
        x_labels = ["Prédit : Calme", "Prédit : Turbulences"]
        y_labels = ["Réalité : Calme", "Réalité : Turbulences"]
        cell_texts = [
            [
                f"<b>{tn} j</b> ({tn / tot * 100:.0f} %)<br>✓ Calme bien anticipé",
                f"<b>{fp} j</b> ({fp / tot * 100:.0f} %)<br>Fausse alerte",
            ],
            [
                f"<b>{fn} j</b> ({fn / tot * 100:.0f} %)<br>Secousse manquée",
                f"<b>{tp} j</b> ({tp / tot * 100:.0f} %)<br>✓ Secousse détectée",
            ],
        ]
    else:
        x_labels = ["Prédit : Baisse / neutre", "Prédit : Hausse"]
        y_labels = ["Réalité : Baisse / neutre", "Réalité : Hausse"]
        cell_texts = [
            [
                f"<b>{tn} j</b> ({tn / tot * 100:.0f} %)<br>✓ Prudence justifiée",
                f"<b>{fp} j</b> ({fp / tot * 100:.0f} %)<br>Fausse hausse prédite",
            ],
            [
                f"<b>{fn} j</b> ({fn / tot * 100:.0f} %)<br>Hausse manquée",
                f"<b>{tp} j</b> ({tp / tot * 100:.0f} %)<br>✓ Hausse bien anticipée",
            ],
        ]

    # Color green on correct diagonal (TN, TP) and amber/red intensity by share on errors
    z_grid = [[tn, fp], [fn, tp]]
    fig = go.Figure(
        data=go.Heatmap(
            z=z_grid,
            x=x_labels,
            y=y_labels,
            text=cell_texts,
            texttemplate="%{text}",
            textfont=dict(size=13, color="#F8FAFC"),
            colorscale=[[0.0, "#1E293B"], [0.5, "#1D4ED8"], [1.0, "#059669"]],
            showscale=False,
            hovertemplate="<b>%{y}</b><br>%{x}<br>%{text}<extra></extra>",
        )
    )
    apply_clean_layout(
        fig,
        title_text=f"Matrice de confusion — {model_label}",
        height=340,
        show_legend=False,
    )
    fig.update_layout(margin=dict(l=14, r=14, t=72, b=32))
    fig.update_xaxes(side="top")
    fig.update_yaxes(autorange="reversed")
    return fig


def render_valuation_ai() -> None:
    db = get_db()
    symbols = available_symbols()
    symbol = st.radio(
        "Sélectionner une crypto",
        symbols,
        horizontal=True,
        format_func=coin_name,
        label_visibility="collapsed",
        key="val_coin",
    )
    st.caption("Contexte historique pédagogique (2017–2026) et probabilités estimées par l'IA — ceci n'est pas un conseil financier.")

    rows = list(db["market_regimes"].find({"symbol": symbol}, {"_id": 0}).sort("date", 1))
    if not rows:
        st.info("Les indicateurs de valorisation sont encore en cours de calcul. Revenez dans un instant.")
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

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Position sur 1 an", f"{latest['price_pct_365d']:.0f}% de la plage annuelle", delta=v_label)
    k2.metric("Écart vs moyenne 200 j", f"{vs_200:+.1f}%" if vs_200 is not None else "n/d", delta=h_label)
    k3.metric("Recul depuis le record (ATH)", f"{dd:.1f}%" if pd.notna(dd) else "n/d")
    if odds:
        k4.metric(
            "Fréquence de hausse à 30 j",
            f"{odds['win_rate_30d'] * 100:.0f}%",
            delta=f"Médiane : {odds['median_ret_30d'] * 100:+.1f}% ({odds['n_days']} j)",
        )
    else:
        k4.metric("Fréquence de hausse à 30 j", "Calcul en cours")

    # Cours historique vs moyenne 200 jours
    fig_cycle = go.Figure()
    fig_cycle.add_trace(go.Scatter(x=df["date_dt"], y=df["close"], name="Cours", line=dict(color="#3B82F6", width=2)))
    if "sma_200" in df.columns and df["sma_200"].notna().any():
        fig_cycle.add_trace(
            go.Scatter(x=df["date_dt"], y=df["sma_200"], name="Tendance moyenne 200 jours", line=dict(color="#F59E0B", dash="dash"))
        )
    apply_clean_layout(
        fig_cycle,
        title_text=f"{coin_name(symbol)} — Cours pluriannuel vs tendance de long terme",
        height=410,
    )
    fig_cycle.update_yaxes(type="log", title="Prix (USDT, échelle log)")
    st.plotly_chart(fig_cycle, width="stretch")

    # Tableau de probabilités historiques + boîte à moustaches 30 j
    c_left, c_right = st.columns([1.2, 1.0], gap="large")
    with c_left:
        st.markdown(f"**Comportement passé de {coin_short(symbol)} après des zones de prix similaires**")
        all_odds = list(db["valuation_odds"].find({"symbol": symbol}, {"_id": 0}))
        if all_odds:
            odf = pd.DataFrame(all_odds)
            show = pd.DataFrame(
                {
                    "Zone de prix": odf["valuation_label"].map(lambda k: VALUATION_UI.get(k, (k,))[0]),
                    "Climat de marché": odf["market_health"].map(lambda k: HEALTH_UI.get(k, (k,))[0]),
                    "Jours observés": odf["n_days"],
                    "Plus haut à 7 j": (odf["win_rate_7d"] * 100).round(0).astype(int).astype(str) + "%",
                    "Plus haut à 30 j": (odf["win_rate_30d"] * 100).round(0).astype(int).astype(str) + "%",
                    "Évolution médiane 30 j": odf["median_ret_30d"].map(lambda x: f"{x * 100:+.1f}%"),
                    "Plus haut à 90 j": (odf["win_rate_90d"] * 100).round(0).astype(int).astype(str) + "%",
                    "Évolution médiane 90 j": odf["median_ret_90d"].map(lambda x: f"{x * 100:+.1f}%"),
                }
            )
            st.dataframe(show, hide_index=True, width="stretch")

    with c_right:
        fwd_df = df.dropna(subset=["fwd_ret_30d"]).copy()
        if not fwd_df.empty:
            fwd_df["Variation à 30 j (%)"] = fwd_df["fwd_ret_30d"] * 100.0
            fwd_df["Zone de prix"] = fwd_df["valuation_label"].map(lambda k: VALUATION_UI.get(k, (k,))[0])
            order = [
                VALUATION_UI[k][0]
                for k in ("Deep Discount", "Cheap", "Fair Value", "Extended", "Overheated")
            ]
            fig_box = px.box(
                fwd_df,
                x="Zone de prix",
                y="Variation à 30 j (%)",
                color="Zone de prix",
                category_orders={"Zone de prix": order},
            )
            fig_box.add_hline(y=0, line_dash="dot", line_color="#64748B")
            apply_clean_layout(
                fig_box,
                title_text="Distribution des rendements à 30 jours selon la zone de prix",
                height=380,
                show_legend=False,
            )
            st.plotly_chart(fig_box, width="stretch")

    st.divider()

    # ---- Section Prévisions IA ----
    st.subheader(f"Prévisions IA & perspectives de risque — {coin_name(symbol)}")
    ens = db["forecasts"].find_one({"symbol": symbol, "model": "ensemble_ml", "horizon": "7d"}, {"_id": 0})
    c_14d = db["forecasts"].find_one({"symbol": symbol, "model": "chronos_bolt_price", "horizon": "14d"}, {"_id": 0})
    c_24h = db["forecasts"].find_one({"symbol": symbol, "model": "chronos_bolt_price", "horizon": "24h"}, {"_id": 0})

    if not ens and not c_14d:
        st.info("Les prévisions IA apparaîtront dès que le calcul GPU sera terminé.")
        return

    a1, a2, a3, a4 = st.columns(4)
    if c_14d and c_14d.get("forecast_points"):
        last_pt = c_14d["forecast_points"][-1]
        a1.metric("Cours médian estimé (+14 j)", f"${last_pt['p50']:,.2f}")
        a2.metric("Fourchette probable (+14 j)", f"${last_pt['p10']:,.0f} – ${last_pt['p90']:,.0f}")
    if ens and "lightgbm" in ens:
        lgb_p = ens["lightgbm"]["latest_prob_stress_7d"]
        lstm_p = ens["bilstm_gpu"]["latest_prob_stress_7d"]
        avg_stress = 0.5 * (lgb_p + lstm_p) * 100.0
        risk_lbl = "Faible" if avg_stress < 25 else ("Modéré" if avg_stress < 55 else "Élevé")
        up_avg = 0.5 * (ens["lightgbm"]["latest_prob_up_7d"] + ens["bilstm_gpu"]["latest_prob_up_7d"]) * 100.0
        a3.metric("Risque de turbulences (7 j)", f"{avg_stress:.0f}%", delta=f"Niveau {risk_lbl.lower()}")
        a4.metric("Probabilité de hausse à 7 j", f"{up_avg:.0f}%")

    fc1, fc2 = st.columns(2, gap="large")
    with fc1:
        if c_14d:
            st.plotly_chart(_plot_fan(c_14d, "Fourchette de prix attendue (+14 jours)", "USDT"), width="stretch")
    with fc2:
        if c_24h:
            st.plotly_chart(_plot_fan(c_24h, "Fourchette de prix attendue (+24 heures)", "USDT"), width="stretch")

    if ens and ens.get("lightgbm", {}).get("shap_top_features"):
        sdf = pd.DataFrame(ens["lightgbm"]["shap_top_features"]).head(8).copy()
        sdf["Facteur"] = sdf["feature"].map(lambda k: FEATURE_LABELS.get(k, k))
        sdf = sdf.sort_values("importance_pct", ascending=True)
        fig_drv = px.bar(
            sdf,
            x="importance_pct",
            y="Facteur",
            orientation="h",
            labels={"importance_pct": "Part d'influence (%)", "Facteur": ""},
        )
        apply_clean_layout(
            fig_drv,
            title_text="Quels facteurs pèsent le plus dans l'analyse IA aujourd'hui ?",
            height=360,
            show_legend=False,
        )
        st.plotly_chart(fig_drv, width="stretch")

    # ---- Section Vérification : Prédictions vs Réalité (Matrice de confusion) ----
    st.divider()
    st.subheader(f"Le modèle a-t-il vu juste ? (Prédictions vs Réalité) — {coin_name(symbol)}")
    if ens and "lightgbm" in ens:
        split_date = ens.get("split_date", "2025-01-01")
        st.caption(
            f"Évaluation hors échantillon depuis le {split_date} : pour chaque journée passée, les prédictions "
            f"faites au jour J (sans connaître la suite) sont comparées au comportement réel observé entre J+1 et J+7."
        )
        sel1, sel2 = st.columns(2)
        target_key = sel1.radio(
            "Signal vérifié",
            ["up", "stress"],
            horizontal=True,
            format_func=lambda k: "Tendance haussière à 7 jours" if k == "up" else "Alerte de turbulences à 7 jours",
            key="val_cm_target",
        )
        model_key = sel2.radio(
            "Modèle IA",
            ["lightgbm", "bilstm_gpu"],
            horizontal=True,
            format_func=lambda m: "LightGBM (arbres)" if m == "lightgbm" else "Bi-LSTM (réseau profond GPU)",
            key="val_cm_model",
        )

        m_data = ens.get(model_key, {})
        cm = m_data.get(f"{target_key}_cm")
        acc = m_data.get(f"test_{target_key}_acc")
        auc = m_data.get(f"test_{target_key}_auc")
        naive_acc = ens.get("naive_baseline", {}).get(f"test_{target_key}_acc")

        if cm:
            cm_left, cm_right = st.columns([1.3, 1.0], gap="large")
            with cm_left:
                model_lbl = "LightGBM" if model_key == "lightgbm" else "Bi-LSTM GPU"
                st.plotly_chart(_plot_confusion_matrix(cm, target_key, model_lbl), width="stretch")

            with cm_right:
                tot_days = int(cm["tn"] + cm["fp"] + cm["fn"] + cm["tp"])
                ok_days = int(cm["tn"] + cm["tp"])
                st.markdown("**Bilan sur données réelles**")
                r1, r2 = st.columns(2)
                delta_naive = f"{(acc - naive_acc) * 100:+.1f} pts vs naïf" if (acc is not None and naive_acc is not None) else None
                r1.metric("Prédictions exactes", f"{acc * 100:.1f}%" if acc is not None else "n/d", delta=delta_naive)
                r2.metric("Score AUC (séparation)", f"{auc:.2f}" if auc is not None else "n/d", delta="0,50 = hasard")
                r3, r4 = st.columns(2)
                r3.metric("Jours vérifiés", f"{tot_days} j")
                r4.metric("Bonnes réponses", f"{ok_days} / {tot_days}")
                if naive_acc is not None:
                    st.caption(
                        f"Référence naïve (prédire simplement que demain ressemble à aujourd'hui) : "
                        f"**{naive_acc * 100:.1f} %** de réussite sur la même période."
                    )
        else:
            st.info("La matrice de confusion sera disponible dès le prochain passage du calcul IA.")

    # Vérification Chronos-Bolt (prévisions de prix glissantes)
    bt_14 = c_14d.get("backtest", {}) if c_14d else {}
    bt_24 = c_24h.get("backtest", {}) if c_24h else {}
    if bt_14.get("mae_chronos") is not None or bt_24.get("mae_chronos") is not None:
        st.markdown("**Vérification des fourchettes de prix Chronos-Bolt (fenêtres réelles passées)**")
        b_cols = st.columns(4)
        if bt_14.get("mae_chronos") is not None:
            b_cols[0].metric(
                "Erreur médiane (+14 j)",
                f"${bt_14['mae_chronos']:,.0f}",
                delta=f"Naïf : ${bt_14['mae_naive']:,.0f}" if bt_14.get("mae_naive") else None,
                delta_color="inverse",
            )
            cov14 = bt_14.get("p10_p90_coverage")
            b_cols[1].metric(
                "Prix dans la zone 80 % (+14 j)",
                f"{cov14 * 100:.0f}%" if cov14 is not None else "n/d",
                delta=f"Direction exacte : {bt_14['dir_hit_rate'] * 100:.0f}%" if bt_14.get("dir_hit_rate") is not None else None,
            )
        if bt_24.get("mae_chronos") is not None:
            b_cols[2].metric(
                "Erreur médiane (+24 h)",
                f"${bt_24['mae_chronos']:,.1f}",
                delta=f"Naïf : ${bt_24['mae_naive']:,.1f}" if bt_24.get("mae_naive") else None,
                delta_color="inverse",
            )
            cov24 = bt_24.get("p10_p90_coverage")
            b_cols[3].metric(
                "Prix dans la zone 80 % (+24 h)",
                f"{cov24 * 100:.0f}%" if cov24 is not None else "n/d",
                delta=f"Direction exacte : {bt_24['dir_hit_rate'] * 100:.0f}%" if bt_24.get("dir_hit_rate") is not None else None,
            )
