"""Generate high-DPI French dark-tech charts directly from CryptoPulse MongoDB data."""
from __future__ import annotations

import os
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from dotenv import load_dotenv
from pymongo import MongoClient

ROOT = Path(__file__).resolve().parents[2]
OUT_DIR = Path(__file__).resolve().parents[1] / "deck" / "images"
OUT_DIR.mkdir(parents=True, exist_ok=True)

load_dotenv(ROOT / ".env")
db = MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27017"))[os.getenv("MONGO_DB", "cryptopulse")]

BG = "#0F172A"
PANEL = "#131D31"
GRID = "#24324A"
TEXT = "#F8FAFC"
MUTED = "#94A3B8"
BLUE = "#38BDF8"
GREEN = "#10B981"
AMBER = "#F59E0B"
RED = "#EF4444"
INDIGO = "#818CF8"

plt.rcParams.update({
    "figure.facecolor": BG,
    "axes.facecolor": PANEL,
    "axes.edgecolor": GRID,
    "axes.labelcolor": TEXT,
    "xtick.color": MUTED,
    "ytick.color": MUTED,
    "text.color": TEXT,
    "font.sans-serif": ["Segoe UI", "DejaVu Sans", "Arial"],
    "axes.grid": True,
    "grid.color": GRID,
    "grid.alpha": 0.45,
    "grid.linestyle": "--",
})


def make_fig1_q1_1s() -> None:
    rows = list(db["event_studies_1s"].find({"study_type": "q1_1s_xcorr"}, {"_id": 0}))
    df = pd.DataFrame(rows).sort_values(["follower", "lag_sec"])

    fig, ax = plt.subplots(figsize=(6.4, 4.1), dpi=300)
    for sym, label, clr in [("ETHUSDT", "BTC & ETH", BLUE), ("SOLUSDT", "BTC & SOL", GREEN)]:
        sub = df[df["follower"] == sym]
        ax.plot(sub["lag_sec"], sub["ret_corr"], marker="o", linewidth=2.4, markersize=5, label=label, color=clr)

    ax.axvline(0, color=RED, linestyle="--", linewidth=1.6)
    ax.annotate("Pic simultané à 0 s\n(BTC-ETH r=0,638 · BTC-SOL r=0,557)",
                xy=(0, 0.638), xytext=(2.2, 0.56),
                arrowprops=dict(arrowstyle="->", color=AMBER, lw=1.4),
                fontsize=9.5, fontweight="bold", color=AMBER,
                bbox=dict(boxstyle="round,pad=0.35", facecolor=BG, edgecolor=AMBER, alpha=0.9))

    ax.set_title("Q1 (Résolution 1 seconde) : Réaction simultanée sur 245 chocs US", fontsize=11.5, fontweight="bold", pad=12)
    ax.set_xlabel("Décalage en secondes (0 = même seconde exacte)", fontsize=10)
    ax.set_ylabel("Corrélation des rendements 1s", fontsize=10)
    ax.set_ylim(-0.05, 0.75)
    ax.legend(facecolor=BG, edgecolor=GRID, fontsize=9.5, loc="upper left")
    fig.tight_layout()
    fig.savefig(OUT_DIR / "fig1_q1_1s_sync.png", dpi=300, facecolor=BG)
    plt.close(fig)


def make_fig2_q3_q2() -> None:
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.2, 4.0), dpi=300)

    # Left: Q3 volume around US macro announcement (BTCUSDT, ALL regimes)
    q3 = pd.DataFrame(list(db["event_studies"].find({"study_type": "q3_curve", "symbol": "BTCUSDT", "regime": "ALL"}, {"_id": 0})))
    for etype, lbl, clr, ls in [
        ("CPI", "Inflation (CPI)", BLUE, "-"),
        ("FOMC", "Fed (FOMC)", AMBER, "-"),
        ("NFP", "Emploi (NFP)", GREEN, "-"),
        ("CTRL", "Jours normaux", MUTED, ":"),
    ]:
        sub = q3[q3["event_type"] == etype].sort_values("rel_min")
        sub = sub[(sub["rel_min"] >= -30) & (sub["rel_min"] <= 60)]
        ax1.plot(sub["rel_min"], sub["med_abn_volume"], label=lbl, color=clr, linestyle=ls, linewidth=2.1)
    ax1.axvline(0, color=RED, linestyle="--", linewidth=1.3)
    ax1.set_title("Q3 : Volume BTC autour des annonces US (× normale)", fontsize=10.8, fontweight="bold", pad=10)
    ax1.set_xlabel("Minutes avant / après l'annonce", fontsize=9.5)
    ax1.set_ylabel("Multiplicateur de volume médian", fontsize=9.5)
    ax1.legend(facecolor=BG, edgecolor=GRID, fontsize=8.5, loc="upper right")

    # Right: Q2 press timing vs volatility (macro_anticipation, BTCUSDT)
    q2 = pd.DataFrame(
        list(db["event_studies"].find({"study_type": "q2_curve", "symbol": "BTCUSDT", "query_group": "macro_anticipation", "event_type": "ALL"}, {"_id": 0}))
    ).sort_values("rel_15m")
    q2 = q2[(q2["rel_15m"] >= -180) & (q2["rel_15m"] <= 240)]
    ax2_r = ax2.twinx()
    l1 = ax2.plot(q2["rel_15m"], q2["mean_vol_ratio"], color=RED, linewidth=2.3, label="Volatilité prix (× normale)")
    l2 = ax2_r.plot(q2["rel_15m"], q2["mean_news_ratio"], color=BLUE, linewidth=2.3, label="Volume d'articles GDELT")
    ax2.axvline(0, color=MUTED, linestyle="--", linewidth=1.3)
    ax2.set_title("Q2 : Les articles suivent la volatilité (+45–60 min)*", fontsize=10.8, fontweight="bold", pad=10)
    ax2.set_xlabel("Minutes vs annonce (*inclut ~15 min de latence GDELT)", fontsize=9.2)
    ax2.set_ylabel("Volatilité prix", color=RED, fontsize=9.5)
    ax2_r.set_ylabel("Articles presse", color=BLUE, fontsize=9.5)
    ax2_r.grid(False)
    lines = l1 + l2
    ax2.legend(lines, [l.get_label() for l in lines], facecolor=BG, edgecolor=GRID, fontsize=8.5, loc="upper left")

    fig.tight_layout()
    fig.savefig(OUT_DIR / "fig2_q3_q2_macro_press.png", dpi=300, facecolor=BG)
    plt.close(fig)


def make_fig3_chronos2_700d() -> None:
    doc = db["forecasts"].find_one({"symbol": "BTCUSDT", "model": "chronos2", "horizon": "14d"}, {"_id": 0})
    tdf = pd.DataFrame(doc["eval_trajectory"])
    tdf["ts"] = pd.to_datetime(tdf["timestamp"])

    fig, ax = plt.subplots(figsize=(6.8, 4.1), dpi=300)
    ax.fill_between(tdf["ts"], tdf["p10"], tdf["p90"], color=BLUE, alpha=0.22, label="Couloir IA 80 % (76,0 % réel dedans)")
    ax.plot(tdf["ts"], tdf["p50"], color=BLUE, linestyle=":", linewidth=1.6, label="Médiane prédite (Chronos-2 LoRA)")
    ax.plot(tdf["ts"], tdf["actual"], color=GREEN, linewidth=1.9, label="Prix réel observé (700 j hors échantillon)")

    ax.set_title("Chronos-2 LoRA (embargo 14 j) vs Prix réel BTC (50 fenêtres, 2025–2026)", fontsize=10.8, fontweight="bold", pad=12)
    ax.set_ylabel("Prix BTC (USDT)", fontsize=9.8)
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%b %y"))
    ax.xaxis.set_major_locator(mdates.MonthLocator(interval=3))
    ax.set_ylim(tdf["p10"].min() * 0.92, tdf["p90"].max() * 1.10)
    ax.legend(facecolor=BG, edgecolor=GRID, fontsize=8.8, loc="lower left")
    fig.tight_layout()
    fig.savefig(OUT_DIR / "fig3_chronos2_700d.png", dpi=300, facecolor=BG)
    plt.close(fig)


def make_fig4_risk_finbert() -> None:
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.2, 4.0), dpi=300, gridspec_kw={"width_ratios": [1.35, 1.0]})

    # Left: Turbulence Catch Rate vs Naive across BTC / ETH / SOL
    coins, ai_rates, naive_rates, aucs = [], [], [], []
    for sym, label in [("BTCUSDT", "BTC"), ("ETHUSDT", "ETH"), ("SOLUSDT", "SOL")]:
        d = db["forecasts"].find_one({"symbol": sym, "model": "chronos2", "horizon": "14d"}, {"_id": 0})
        tr = d["track_record"]
        n_t = max(1, tr["n_turbulent"])
        coins.append(f"{label}\n(AUC={tr['risk_auc']:.2f})")
        ai_rates.append(tr["n_caught"] / n_t * 100.0)
        naive_rates.append(tr["naive_caught"] / n_t * 100.0)
        aucs.append((tr["n_caught"], n_t, tr["naive_caught"]))

    x = np.arange(len(coins))
    w = 0.35
    b1 = ax1.bar(x - w / 2, ai_rates, w, label="Chronos-2 LoRA (IA unifiée)", color=BLUE)
    b2 = ax1.bar(x + w / 2, naive_rates, w, label="Référence naïve (état du jour)", color=MUTED)
    for rect, (nc, nt, _) in zip(b1, aucs):
        ax1.text(rect.get_x() + rect.get_width() / 2, rect.get_height() + 2, f"{nc}/{nt}", ha="center", va="bottom", fontsize=9, fontweight="bold", color=BLUE)
    for rect, (_, nt, nvc) in zip(b2, aucs):
        ax1.text(rect.get_x() + rect.get_width() / 2, rect.get_height() + 2, f"{nvc}/{nt}", ha="center", va="bottom", fontsize=9, color=MUTED)

    ax1.set_xticks(x)
    ax1.set_xticklabels(coins, fontsize=9.5)
    ax1.set_ylim(0, 112)
    ax1.set_ylabel("% des semaines de turbulences détectées", fontsize=9.5)
    ax1.set_title("Détection précoce du risque (7 j) vs Règle naïve", fontsize=10.8, fontweight="bold", pad=10)
    ax1.legend(facecolor=BG, edgecolor=GRID, fontsize=8.8, loc="upper right")

    # Right: FinBERT GPU distribution on 157,353 headlines
    pos = db["news_articles"].count_documents({"finbert_label": "positive"})
    neu = db["news_articles"].count_documents({"finbert_label": "neutral"})
    neg = db["news_articles"].count_documents({"finbert_label": "negative"})
    tot = max(1, pos + neu + neg)
    cats = ["Positif", "Neutre", "Négatif"]
    vals = [pos, neu, neg]
    clrs = [GREEN, INDIGO, RED]
    bars = ax2.bar(cats, [v / 1000.0 for v in vals], color=clrs, width=0.52)
    for bar, v in zip(bars, vals):
        ax2.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + 2, f"{v:,}\n({v/tot*100:.0f} %)", ha="center", va="bottom", fontsize=9, fontweight="bold", color=TEXT)
    ax2.set_ylim(0, max(vals) / 1000.0 * 1.24)
    ax2.set_ylabel("Milliers d'articles notés", fontsize=9.5)
    ax2.set_title(f"Sentiment FinBERT GPU ({tot:,} titres)", fontsize=10.8, fontweight="bold", pad=10)

    fig.tight_layout()
    fig.savefig(OUT_DIR / "fig4_risk_finbert.png", dpi=300, facecolor=BG)
    plt.close(fig)


def main() -> None:
    make_fig1_q1_1s()
    make_fig2_q3_q2()
    make_fig3_chronos2_700d()
    make_fig4_risk_finbert()
    print("Generated 4 real-data charts in", OUT_DIR)


if __name__ == "__main__":
    main()
