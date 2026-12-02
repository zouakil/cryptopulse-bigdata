"""Aides partagées, libellés en français, style CSS et requêtes MongoDB pour CryptoPulse."""
from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Any

import plotly.graph_objects as go
import streamlit as st
from dotenv import load_dotenv
from pymongo import MongoClient

load_dotenv()

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "cryptopulse")
ENV_SYMBOLS = [
    s.strip().upper() for s in os.getenv("SYMBOLS", "btcusdt,ethusdt,solusdt").split(",") if s.strip()
]

COIN_META: dict[str, tuple[str, str]] = {
    "BTCUSDT": ("Bitcoin", "BTC"),
    "ETHUSDT": ("Ethereum", "ETH"),
    "SOLUSDT": ("Solana", "SOL"),
}

# Clé interne -> (Libellé clair, description courte, fond badge, texte badge)
HEALTH_UI: dict[str, tuple[str, str, str, str]] = {
    "Calm / Bull": (
        "Tendance haussière saine",
        "Évolue au-dessus de sa moyenne 200 jours dans un climat calme.",
        "#064E3B",
        "#6EE7B7",
    ),
    "Euphoria / Overheated": (
        "Rallye surchauffé",
        "Forte hausse très au-dessus de la tendance — risque de repli accru.",
        "#78350F",
        "#FDE68A",
    ),
    "Neutral / Sideways": (
        "Marché calme / latéral",
        "Évolue dans une fourchette sans tendance marquée.",
        "#1E293B",
        "#CBD5E1",
    ),
    "Bear / Downtrend": (
        "Tendance baissière",
        "Reste sous sa moyenne 200 jours — climat prudent sur le marché.",
        "#451A1A",
        "#FCA5A5",
    ),
    "High Stress": (
        "Turbulences élevées",
        "Variations et volumes plus agités que d'habitude — vigilance requise.",
        "#713F12",
        "#FDE047",
    ),
    "Panic / Capitulation": (
        "Mouvement de panique",
        "Pic extrême de volatilité et forte baisse — forte nervosité.",
        "#7F1D1D",
        "#FECACA",
    ),
}

VALUATION_UI: dict[str, tuple[str, str, str]] = {
    "Deep Discount": ("Décote importante", "#064E3B", "#6EE7B7"),
    "Cheap": ("Sous la moyenne", "#14532D", "#86EFAC"),
    "Fair Value": ("Prix équilibré", "#1E3A8A", "#93C5FD"),
    "Extended": ("Au-dessus de la moyenne", "#78350F", "#FCD34D"),
    "Overheated": ("Très élevé / Surchauffé", "#7F1D1D", "#FCA5A5"),
}

ACTIVITY_UI: dict[str, tuple[str, str, str]] = {
    "normal": ("Activité calme", "#064E3B", "#6EE7B7"),
    "high": ("Activité soutenue", "#78350F", "#FCD34D"),
    "extreme": ("Pic inhabituel", "#7F1D1D", "#FCA5A5"),
}

FEATURE_LABELS: dict[str, str] = {
    "ret_1d": "Variation sur 1 jour",
    "ret_3d": "Dynamique sur 3 jours",
    "ret_7d": "Dynamique sur 7 jours",
    "ret_30d": "Tendance sur 30 jours",
    "realized_vol": "Amplitude des prix récente",
    "vol_z_30d": "Volatilité vs moyenne 30j",
    "volume_z_30d": "Volume d'échange vs moyenne 30j",
    "range_pct": "Écart haut–bas journalier",
    "rsi_14": "Indice de force relative (RSI 14j)",
    "close_to_sma50": "Écart à la moyenne 50 jours",
    "mayer_multiple": "Écart à la moyenne 200 jours",
    "price_pct_365d": "Position dans la fourchette 1 an",
    "drawdown_ath_pct": "Recul depuis le record historique",
    "dff_val": "Taux directeur US (Fed)",
    "dff_chg_30d": "Variation des taux sur 30 jours",
    "t10y2y_val": "Courbe des taux US (10a–2a)",
    "cpi_chg_30d": "Tendance de l'inflation US",
    "is_macro_flag": "Jour d'annonce économique US",
    "vix_val": "Peur des marchés actions (VIX)",
    "dxy_val": "Force du Dollar US (DXY)",
    "hy_spread_val": "Tension sur le crédit (High Yield)",
    "dgs10_val": "Taux d'emprunt US à 10 ans",
    "walcl_chg_30d": "Liquidité de la Fed (30j)",
    "news_articles": "Volume d'articles crypto",
    "news_tone": "Ton des actualités crypto",
    "macro_news_tone": "Ton des actualités économiques",
}

TITLE_FILTER_REGEX: dict[str, str] = {
    "ALL": r"\b(bitcoin|btc|ethereum|solana|crypto|cryptocurrency|blockchain|stablecoin|federal reserve|fomc|inflation|cpi|interest rate|payrolls|powell)\b(?!\s+beach)",
    "BTCUSDT": r"\b(bitcoin|btc)\b",
    "ETHUSDT": r"\b(ethereum|ether)\b",
    "SOLUSDT": r"\bsolana\b(?!\s+beach)",
    "MACRO": r"\b(federal reserve|fomc|powell|inflation|cpi|pce|ppi|payrolls|interest rate|rate cut|rate hike|treasury yield)\b",
}


def coin_name(symbol: str) -> str:
    full, short = COIN_META.get(symbol, (symbol, symbol))
    return f"{full} ({short})"


def coin_short(symbol: str) -> str:
    return COIN_META.get(symbol, (symbol, symbol))[1]


@st.cache_resource
def get_db():
    return MongoClient(MONGO_URI)[MONGO_DB]


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def available_symbols() -> list[str]:
    db_syms = set(get_db().live_metrics.distinct("symbol"))
    merged = sorted(db_syms | set(ENV_SYMBOLS))
    preferred = [s for s in ("BTCUSDT", "ETHUSDT", "SOLUSDT") if s in merged]
    extras = [s for s in merged if s not in preferred]
    return preferred + extras or ["BTCUSDT", "ETHUSDT", "SOLUSDT"]


def pill_html(label: str, bg: str, fg: str) -> str:
    return (
        f'<span style="display:inline-block;background:{bg};color:{fg};'
        f'padding:3px 10px;border-radius:999px;font-weight:600;font-size:0.78rem;'
        f'letter-spacing:0.01em;margin-right:6px;">{label}</span>'
    )


def tone_pill(tone: float | None) -> str:
    if tone is None:
        return pill_html("Neutre", "#1E293B", "#CBD5E1")
    if tone >= 0.8:
        return pill_html("Positif", "#064E3B", "#6EE7B7")
    if tone <= -1.2:
        return pill_html("Négatif", "#7F1D1D", "#FCA5A5")
    return pill_html("Mitigé / Neutre", "#1E293B", "#CBD5E1")


def format_age(dt: datetime | None) -> str:
    if dt is None:
        return "n/d"
    t = dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    mins = max(0, int((utc_now() - t).total_seconds() // 60))
    if mins < 60:
        return f"il y a {mins} min"
    hrs = mins // 60
    if hrs < 48:
        return f"il y a {hrs} h"
    return f"il y a {hrs // 24} j"


def apply_clean_layout(
    fig: go.Figure,
    title_text: str | None = None,
    height: int = 380,
    show_legend: bool = True,
    bottom_legend: bool = True,
) -> go.Figure:
    """Apply consistent dark theme and generous title/legend padding so labels never overlap."""
    layout_kwargs: dict[str, Any] = {
        "template": "plotly_dark",
        "paper_bgcolor": "rgba(0,0,0,0)",
        "plot_bgcolor": "rgba(0,0,0,0)",
        "height": height,
        "showlegend": show_legend,
        "margin": dict(l=14, r=14, t=70 if title_text else 42, b=68 if (show_legend and bottom_legend) else 24),
    }
    if title_text:
        layout_kwargs["title"] = dict(text=title_text, x=0.01, y=0.96, pad=dict(b=14))
    if show_legend and bottom_legend:
        layout_kwargs["legend"] = dict(
            orientation="h",
            yanchor="top",
            y=-0.20,
            xanchor="center",
            x=0.5,
            title_text="",
        )
    fig.update_layout(**layout_kwargs)
    return fig


def inject_theme_css() -> None:
    """Clean dark terminal CSS with comfortable spacing around headings and charts."""
    st.markdown(
        """
        <style>
        .block-container {padding-top: 1.5rem; padding-bottom: 2.2rem; max-width: 1400px;}
        .block-container h2, .block-container h3 {margin-top: 1.25rem !important; margin-bottom: 0.75rem !important;}
        .stPlotlyChart {margin-top: 0.35rem; margin-bottom: 0.85rem;}
        .cp-card {
            background: #131924;
            border: 1px solid #1F2937;
            border-radius: 14px;
            padding: 16px 18px;
            margin-bottom: 12px;
        }
        .cp-title {font-size: 0.95rem; font-weight: 600; color: #94A3B8; margin-bottom: 4px;}
        .cp-price {font-size: 1.75rem; font-weight: 700; color: #F8FAFC; line-height: 1.15;}
        .cp-sub {font-size: 0.83rem; color: #94A3B8; margin-top: 10px; line-height: 1.4;}
        .cp-macro-pill {
            background: #131924;
            border: 1px solid #1F2937;
            border-radius: 10px;
            padding: 11px 14px;
            margin-bottom: 6px;
        }
        .cp-news-item {
            background: #131924;
            border: 1px solid #1F2937;
            border-radius: 10px;
            padding: 10px 13px;
            margin-bottom: 8px;
        }
        .cp-news-item a {color: #E2E8F0; text-decoration: none; font-weight: 600; font-size: 0.9rem;}
        .cp-news-item a:hover {color: #60A5FA; text-decoration: underline;}
        </style>
        """,
        unsafe_allow_html=True,
    )


@st.cache_data(ttl=120)
def load_macro_snapshot() -> dict[str, Any]:
    """Latest US economy metrics from FRED/FOMC stored in MongoDB."""
    db = get_db()
    rows = list(db["macro_daily"].find({}, {"_id": 0}).sort("date", -1).limit(35))
    latest: dict[str, Any] = {}
    for key in ("DFEDTARU", "VIXCLS", "DTWEXBGS", "T10Y2Y", "BAMLH0A0HYM2", "DGS10", "WALCL"):
        for r in rows:
            if r.get(key) is not None:
                latest[key] = r[key]
                break

    last_cpi = db["macro_events"].find_one({"event_type": "CPI"}, {"_id": 0}, sort=[("t0_utc", -1)])
    last_ev = db["macro_events"].find_one({}, {"_id": 0}, sort=[("t0_utc", -1)])
    return {
        "fed_rate": latest.get("DFEDTARU"),
        "vix": latest.get("VIXCLS"),
        "dxy": latest.get("DTWEXBGS"),
        "yield_spread": latest.get("T10Y2Y"),
        "hy_spread": latest.get("BAMLH0A0HYM2"),
        "cpi_yoy": last_cpi.get("yoy_pct") if last_cpi else None,
        "last_event": last_ev,
    }


@st.cache_data(ttl=120)
def load_recent_articles(
    coin_filter: str = "ALL",
    search_text: str = "",
    limit: int = 12,
) -> list[dict[str, Any]]:
    """Fetch recent verified GDELT GKG headlines with URLs, clean filtering, and title deduplication."""
    db = get_db()
    and_clauses: list[dict[str, Any]] = []
    if coin_filter in TITLE_FILTER_REGEX:
        and_clauses.append({"title": {"$regex": TITLE_FILTER_REGEX[coin_filter], "$options": "i"}})
    if search_text.strip():
        and_clauses.append({"title": {"$regex": search_text.strip(), "$options": "i"}})
    query: dict[str, Any] = {"$and": and_clauses} if and_clauses else {}

    raw = list(
        db["news_articles"]
        .find(query, {"_id": 0})
        .sort("published_at", -1)
        .limit(limit * 4)
    )
    seen_titles: set[str] = set()
    out: list[dict[str, Any]] = []
    for art in raw:
        key = art.get("title", "").strip().lower()
        if not key or key in seen_titles:
            continue
        seen_titles.add(key)
        out.append(art)
        if len(out) >= limit:
            break
    return out
