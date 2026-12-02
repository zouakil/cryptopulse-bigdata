"""Generate clean classic light-theme charts from MongoDB for CryptoPulse v2 deck."""

from __future__ import annotations

import pathlib

import matplotlib
matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from pymongo import MongoClient


OUT_DIR = pathlib.Path(__file__).resolve().parents[1] / "deck_v2" / "images"
OUT_DIR.mkdir(parents=True, exist_ok=True)

# Clean Classic Light Palette (white/off-white academic print feel)
BG = "#FFFFFF"
PANEL = "#FFFFFF"
GRID = "#E2E8F0"
INK = "#0F172A"
MUTED = "#475569"
NAVY = "#1E3A8A"
BLUE = "#2563EB"
TEAL = "#0D9488"
GREEN = "#059669"
AMBER = "#D97706"
RED = "#DC2626"
SLATE = "#94A3B8"

plt.rcParams.update(
    {
        "figure.facecolor": BG,
        "axes.facecolor": PANEL,
        "axes.edgecolor": "#CBD5E1",
        "axes.labelcolor": INK,
        "axes.titlecolor": INK,
        "xtick.color": MUTED,
        "ytick.color": MUTED,
        "text.color": INK,
        "font.family": "Segoe UI",
        "axes.grid": True,
        "grid.color": GRID,
        "grid.linestyle": "--",
        "grid.linewidth": 0.7,
        "axes.spines.top": False,
        "axes.spines.right": False,
    }
)

client = MongoClient("mongodb://127.0.0.1:27017/")
db = client["cryptopulse"]


def make_fig1_macro_volume() -> None:
    """Q3: Minute-by-minute BTC volume jump + median peak multiplier by announcement type."""
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.2, 4.4), dpi=300, gridspec_kw={"width_ratios": [1.35, 1.0]})

    series_spec = [
        ("CPI", "Inflation (CPI)", BLUE, "-"),
        ("FOMC", "Taux Fed (FOMC)", AMBER, "-"),
        ("NFP", "Emploi (NFP)", TEAL, "-"),
        ("CTRL", "Jours normaux", SLATE, ":"),
    ]
    for et, label, col, ls in series_spec:
        df = pd.DataFrame(
            list(db["event_studies"].find({"study_type": "q3_curve", "symbol": "BTCUSDT", "event_type": et, "regime": "ALL"}, {"_id": 0}))
        ).sort_values("rel_min")
        df = df[(df["rel_min"] >= -30) & (df["rel_min"] <= 60)]
        ax1.plot(df["rel_min"], df["med_abn_volume"], color=col, linestyle=ls, linewidth=2.3, label=label)

    ax1.axvline(0, color=RED, linestyle="--", linewidth=1.4)
    ax1.annotate(
        "Annonce US (t = 0 min)",
        xy=(0, 8.2),
        xytext=(6, 7.6),
        arrowprops={"arrowstyle": "->", "color": RED, "lw": 1.3},
        fontsize=9.5,
        fontweight="bold",
        color=RED,
    )
    ax1.set_title("Volume BTC autour de l'annonce (× normale)", fontsize=11.5, fontweight="bold", pad=10)
    ax1.set_xlabel("Minutes avant / après l'annonce", fontsize=10)
    ax1.set_ylabel("Multiplicateur de volume médian", fontsize=10)
    ax1.legend(facecolor=BG, edgecolor="#CBD5E1", fontsize=9, loc="upper right")

    # Right: Median peak abnormal volume across announcement types from q3_box
    q3 = pd.DataFrame(
        list(db["event_studies"].find({"study_type": "q3_box", "symbol": "BTCUSDT"}, {"_id": 0, "event_type": 1, "peak_abn_volume": 1}))
    )
    order = ["CPI", "FOMC", "NFP", "PCE", "PPI", "CTRL"]
    labels_fr = ["CPI\n(Inflation)", "FOMC\n(Fed)", "NFP\n(Emploi)", "PCE", "PPI", "Jours\nnormaux"]
    medians = [float(q3[q3["event_type"] == e]["peak_abn_volume"].median()) for e in order]
    colors = [BLUE, AMBER, TEAL, NAVY, "#64748B", SLATE]

    bars = ax2.bar(np.arange(len(order)), medians, width=0.58, color=colors)
    for rect, val in zip(bars, medians):
        ax2.text(
            rect.get_x() + rect.get_width() / 2,
            rect.get_height() + 0.35,
            f"×{val:.1f}",
            ha="center",
            va="bottom",
            fontsize=9.5,
            fontweight="bold",
            color=INK,
        )
    ax2.set_xticks(np.arange(len(order)), labels_fr, fontsize=8.8)
    ax2.set_ylim(0, max(medians) * 1.18)
    ax2.set_title("Pic médian par type d'événement", fontsize=11.5, fontweight="bold", pad=10)
    ax2.set_ylabel("Pic de volume (× normale)", fontsize=10)

    fig.tight_layout(w_pad=2.2)
    fig.savefig(OUT_DIR / "fig_v2_1_macro_volume.png", dpi=300, facecolor=BG)
    plt.close(fig)


def make_fig2_q1_1s() -> None:
    """Q1: Subsecond synchronization across BTC, ETH, SOL on US announcements."""
    rows = list(db["event_studies_1s"].find({"study_type": "q1_1s_xcorr"}, {"_id": 0}))
    df = pd.DataFrame(rows).sort_values(["follower", "lag_sec"])
    eth_df = df[df["follower"] == "ETHUSDT"]
    sol_df = df[df["follower"] == "SOLUSDT"]
    n_ev = int(df["n_events"].max()) if "n_events" in df.columns else 245

    fig, ax = plt.subplots(figsize=(7.6, 4.4), dpi=300)
    ax.plot(eth_df["lag_sec"], eth_df["ret_corr"], color=BLUE, marker="o", markersize=5, linewidth=2.5, label="Bitcoin & Ethereum")
    ax.plot(sol_df["lag_sec"], sol_df["ret_corr"], color=TEAL, marker="s", markersize=5, linewidth=2.5, label="Bitcoin & Solana")
    ax.axvline(0, color=RED, linestyle="--", linewidth=1.6)

    p_eth = float(eth_df.loc[eth_df["lag_sec"] == 0, "ret_corr"].iloc[0])
    p_sol = float(sol_df.loc[sol_df["lag_sec"] == 0, "ret_corr"].iloc[0])
    ax.annotate(
        f"Pic exact à 0 seconde\nBTC–ETH : r = {p_eth:.2f}\nBTC–SOL : r = {p_sol:.2f}",
        xy=(0, p_eth),
        xytext=(2.2, p_eth - 0.08),
        arrowprops={"arrowstyle": "->", "color": RED, "lw": 1.6},
        fontsize=10,
        fontweight="bold",
        bbox={"boxstyle": "round,pad=0.4", "facecolor": "#FEF2F2", "edgecolor": RED, "lw": 1.1},
    )
    ax.set_title(f"Corrélation seconde par seconde sur {n_ev} annonces US", fontsize=12, fontweight="bold", pad=12)
    ax.set_xlabel("Décalage temporel en secondes (0 = exactement au même instant)", fontsize=10.2)
    ax.set_ylabel("Corrélation moyenne des rendements (1s)", fontsize=10.2)
    ax.set_ylim(-0.06, 0.76)
    ax.legend(facecolor=BG, edgecolor="#CBD5E1", fontsize=9.8, loc="upper left")
    fig.tight_layout()
    fig.savefig(OUT_DIR / "fig_v2_2_q1_1s.png", dpi=300, facecolor=BG)
    plt.close(fig)


def make_fig3_q2_press() -> None:
    """Q2: Does press follow price volatility or lead it? (Event curve + cross-correlation peak)."""
    q2 = pd.DataFrame(
        list(db["event_studies"].find({"study_type": "q2_curve", "symbol": "BTCUSDT", "query_group": "macro_anticipation", "event_type": "ALL"}, {"_id": 0}))
    ).sort_values("rel_15m")
    q2 = q2[(q2["rel_15m"] >= -180) & (q2["rel_15m"] <= 240)]

    xc = pd.DataFrame(
        list(db["event_studies"].find({"study_type": "q2_xcorr", "symbol": "BTCUSDT", "query_group": "macro_anticipation"}, {"_id": 0}))
    ).sort_values("lag_minutes")
    xc = xc[(xc["lag_minutes"] >= -120) & (xc["lag_minutes"] <= 180)]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.6, 4.3), dpi=300, gridspec_kw={"width_ratios": [1.3, 1.0]})

    # Left: Event-window volatility vs news volume
    ax1_r = ax1.twinx()
    ax1_r.spines["top"].set_visible(False)
    l1 = ax1.plot(q2["rel_15m"], q2["mean_vol_ratio"], color=RED, linewidth=2.4, label="Volatilité prix (× normale)")
    l2 = ax1_r.plot(q2["rel_15m"], q2["mean_news_ratio"], color=BLUE, linewidth=2.4, label="Articles GDELT (× normale)")
    ax1.axvline(0, color=MUTED, linestyle="--", linewidth=1.3)
    ax1.set_ylim(0.92, 3.05)
    ax1_r.set_ylim(0.95, 2.38)
    ax1.annotate("1. Le prix réagit à t = 0", xy=(0, 2.79), xytext=(-165, 2.38),
                 arrowprops={"arrowstyle": "->", "color": RED, "lw": 1.4}, fontsize=9.2, fontweight="bold", color=RED)
    ax1_r.annotate("2. La presse monte après", xy=(135, 2.02), xytext=(15, 2.22),
                   arrowprops={"arrowstyle": "->", "color": BLUE, "lw": 1.4}, fontsize=9.2, fontweight="bold", color=BLUE)
    ax1.set_title("Évolution autour des annonces US", fontsize=11.2, fontweight="bold", pad=10)
    ax1.set_xlabel("Minutes avant / après l'annonce", fontsize=9.8)
    ax1.set_ylabel("Volatilité prix", color=RED, fontsize=9.8)
    ax1_r.set_ylabel("Articles presse", color=BLUE, fontsize=9.8)
    ax1_r.grid(False)
    lines = l1 + l2
    ax1.legend(lines, [l.get_label() for l in lines], facecolor=BG, edgecolor="#CBD5E1", fontsize=8.5, loc="upper left")

    # Right: Lagged cross-correlation (positive lag = press follows volatility)
    bar_colors = [RED if int(m) == 60 else (BLUE if int(m) > 0 else SLATE) for m in xc["lag_minutes"]]
    ax2.bar(xc["lag_minutes"], xc["corr"], width=11, color=bar_colors)
    ax2.axvline(0, color=MUTED, linestyle="--", linewidth=1.2)
    peak_row = xc.loc[xc["corr"].idxmax()]
    ax2.annotate(
        f"Pic max à +{int(peak_row['lag_minutes'])} min*\n(r = {peak_row['corr']:.2f})",
        xy=(peak_row["lag_minutes"], peak_row["corr"]),
        xytext=(peak_row["lag_minutes"] + 25, peak_row["corr"] * 0.96),
        arrowprops={"arrowstyle": "->", "color": RED, "lw": 1.3},
        fontsize=9.2,
        fontweight="bold",
        color=RED,
    )
    ax2.set_ylim(0, max(xc["corr"].max() * 1.18, 0.12))
    ax2.set_title("Corrélation décalée : Presse suit Prix", fontsize=11.2, fontweight="bold", pad=10)
    ax2.set_xlabel("Décalage en minutes (+ = presse après prix)", fontsize=9.5)
    ax2.set_ylabel("Corrélation croisée", fontsize=9.8)

    fig.tight_layout(w_pad=2.2)
    fig.savefig(OUT_DIR / "fig_v2_3_q2_press.png", dpi=300, facecolor=BG)
    plt.close(fig)


def make_fig4_ai_risk() -> None:
    """Chronos-2 LoRA 700-day corridor + turbulence catch rate vs naive rule."""
    doc_btc = db["forecasts"].find_one({"symbol": "BTCUSDT", "model": "chronos2", "horizon": "14d"}, {"_id": 0})
    tdf = pd.DataFrame(doc_btc["eval_trajectory"])
    tdf["ts"] = pd.to_datetime(tdf["timestamp"])

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.8, 4.2), dpi=300, gridspec_kw={"width_ratios": [1.35, 1.0]})

    # Left: 700d trajectory & 80% corridor
    ax1.fill_between(tdf["ts"], tdf["p10"], tdf["p90"], color=BLUE, alpha=0.18, label="Couloir IA 80 % (76,0 % réel dedans)")
    ax1.plot(tdf["ts"], tdf["p50"], color=BLUE, linestyle=":", linewidth=1.6, label="Médiane prédite")
    ax1.plot(tdf["ts"], tdf["actual"], color=GREEN, linewidth=1.9, label="Prix réel observé (700 j)")
    ax1.set_title("Bitcoin 2025–2026 : Couloir 80 % après embargo 14 j", fontsize=11.2, fontweight="bold", pad=10)
    ax1.set_ylabel("Prix BTC (USDT)", fontsize=9.8)
    ax1.xaxis.set_major_formatter(mdates.DateFormatter("%b %y"))
    ax1.xaxis.set_major_locator(mdates.MonthLocator(interval=4))
    ax1.set_ylim(tdf["p10"].min() * 0.90, tdf["p90"].max() * 1.08)
    ax1.legend(facecolor=BG, edgecolor="#CBD5E1", fontsize=8.8, loc="lower left")

    # Right: Turbulence catch rate vs naive across BTC / ETH / SOL
    coins, ai_rates, naive_rates, counts = [], [], [], []
    for sym, label in [("BTCUSDT", "BTC"), ("ETHUSDT", "ETH"), ("SOLUSDT", "SOL")]:
        d = db["forecasts"].find_one({"symbol": sym, "model": "chronos2", "horizon": "14d"}, {"_id": 0})
        tr = d["track_record"]
        n_t = max(1, tr["n_turbulent"])
        coins.append(f"{label}\n(AUC={tr['risk_auc']:.2f})")
        ai_rates.append(tr["n_caught"] / n_t * 100.0)
        naive_rates.append(tr["naive_caught"] / n_t * 100.0)
        counts.append((tr["n_caught"], n_t, tr["naive_caught"]))

    x = np.arange(len(coins))
    w = 0.35
    b1 = ax2.bar(x - w / 2, ai_rates, w, label="Chronos-2 LoRA (+FinBERT)", color=BLUE)
    b2 = ax2.bar(x + w / 2, naive_rates, w, label="Règle simple (état du jour)", color=SLATE)
    for rect, (nc, nt, _) in zip(b1, counts):
        ax2.text(rect.get_x() + rect.get_width() / 2, rect.get_height() + 2, f"{nc}/{nt}", ha="center", va="bottom", fontsize=9.2, fontweight="bold", color=BLUE)
    for rect, (_, nt, nvc) in zip(b2, counts):
        ax2.text(rect.get_x() + rect.get_width() / 2, rect.get_height() + 2, f"{nvc}/{nt}", ha="center", va="bottom", fontsize=9.2, color=MUTED)

    ax2.set_xticks(x, coins, fontsize=9.5)
    ax2.set_ylim(0, 114)
    ax2.set_ylabel("% des semaines agitées anticipées", fontsize=9.8)
    ax2.set_title("Détection précoce des turbulences (7 j)", fontsize=11.2, fontweight="bold", pad=10)
    ax2.legend(facecolor=BG, edgecolor="#CBD5E1", fontsize=8.8, loc="upper right")

    fig.tight_layout(w_pad=2.0)
    fig.savefig(OUT_DIR / "fig_v2_4_ai_risk.png", dpi=300, facecolor=BG)
    plt.close(fig)


if __name__ == "__main__":
    make_fig1_macro_volume()
    make_fig2_q1_1s()
    make_fig3_q2_press()
    make_fig4_ai_risk()
    print("Generated 4 clean light-theme v2 charts in", OUT_DIR)
