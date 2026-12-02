"""Shared English investor UI labels, chart spacing helpers, CSS theme, and MongoDB queries."""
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

# Internal key -> (Neutral plain-English label, short explanation, badge bg, badge fg)
HEALTH_UI: dict[str, tuple[str, str, str, str]] = {
    "Calm / Bull": (
        "Steady Uptrend",
        "Trading above its 200-day average in relatively calm conditions.",
        "#064E3B",
        "#6EE7B7",
    ),
    "Euphoria / Overheated": (
        "Extended Rally",
        "Far above its 200-day trend — historically prone to sharper pullbacks.",
        "#78350F",
        "#FDE68A",
    ),
    "Neutral / Sideways": (
        "Calm / Range-Bound",
        "Moving sideways without a strong directional trend.",
        "#1E293B",
        "#CBD5E1",
    ),
    "Bear / Downtrend": (
        "Downtrend",
        "Trading below its 200-day average — cautious market backdrop.",
        "#451A1A",
        "#FCA5A5",
    ),
    "High Stress": (
        "Elevated Turbulence",
        "Larger price swings and heavier volume than usual — caution advised.",
        "#713F12",
        "#FDE047",
    ),
    "Panic / Capitulation": (
        "Extreme Stress",
        "Severe volatility spike and rapid downside pressure.",
        "#7F1D1D",
        "#FECACA",
    ),
}

# Purely historical relative-position labels (informational only, not buy/sell advice)
VALUATION_UI: dict[str, tuple[str, str, str]] = {
    "Deep Discount": ("Lower Historical Range", "#064E3B", "#6EE7B7"),
    "Cheap": ("Below 1-Year Median", "#14532D", "#86EFAC"),
    "Fair Value": ("Mid Historical Range", "#1E3A8A", "#93C5FD"),
    "Extended": ("Above 1-Year Median", "#78350F", "#FCD34D"),
    "Overheated": ("Upper Historical Range", "#7F1D1D", "#FCA5A5"),
}

ACTIVITY_UI: dict[str, tuple[str, str, str]] = {
    "normal": ("Calm Activity", "#064E3B", "#6EE7B7"),
    "high": ("Elevated Activity", "#78350F", "#FCD34D"),
    "extreme": ("Unusual Spike", "#7F1D1D", "#FCA5A5"),
}

DRIVER_GROUP_LABELS: dict[str, str] = {
    "price_technicals": "Price Trend & Volatility",
    "market_regime": "Market Cycle & Range",
    "macro_fred_lagged": "US Macro & Liquidity (FRED)",
    "finbert_news": "FinBERT & GDELT News",
    "btc_cross_asset": "Bitcoin Co-Movement",
    "macro_calendar": "US Economic Calendar",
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


def kpi_card_html(title: str, value: str, note: str = "", accent: str = "#94A3B8") -> str:
    """Wrap-safe KPI card that never clips long investor context behind ellipses (...)."""
    note_block = f'<div class="cp-kpi-note" style="color:{accent};">{note}</div>' if note else ""
    return (
        f'<div class="cp-kpi">'
        f'<div class="cp-kpi-title">{title}</div>'
        f'<div class="cp-kpi-val">{value}</div>'
        f'{note_block}'
        f'</div>'
    )


def tone_pill(tone: float | None, finbert_label: str | None = None, finbert_score: float | None = None) -> str:
    """Display FinBERT ML sentiment when available, otherwise fall back cleanly to GDELT tone."""
    if finbert_score is not None:
        lbl = (finbert_label or "neutral").lower()
        if lbl == "positive" or finbert_score >= 0.25:
            return pill_html(f"FinBERT: Positive ({finbert_score:+.2f})", "#064E3B", "#6EE7B7")
        if lbl == "negative" or finbert_score <= -0.25:
            return pill_html(f"FinBERT: Negative ({finbert_score:+.2f})", "#7F1D1D", "#FCA5A5")
        return pill_html("FinBERT: Neutral", "#1E293B", "#CBD5E1")

    if tone is None:
        return pill_html("Neutral", "#1E293B", "#CBD5E1")
    if tone >= 0.8:
        return pill_html("Positive Tone", "#064E3B", "#6EE7B7")
    if tone <= -1.2:
        return pill_html("Negative Tone", "#7F1D1D", "#FCA5A5")
    return pill_html("Mixed / Neutral", "#1E293B", "#CBD5E1")


def format_age(dt: datetime | None) -> str:
    if dt is None:
        return "n/a"
    t = dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    mins = max(0, int((utc_now() - t).total_seconds() // 60))
    if mins < 60:
        return f"{mins}m ago"
    hrs = mins // 60
    if hrs < 48:
        return f"{hrs}h ago"
    return f"{hrs // 24}d ago"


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
        "margin": dict(l=14, r=14, t=72 if title_text else 44, b=72 if (show_legend and bottom_legend) else 28),
    }
    if title_text:
        layout_kwargs["title"] = dict(text=title_text, x=0.01, y=0.96, pad=dict(b=16))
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
        .block-container {padding-top: 1.5rem; padding-bottom: 2.4rem; max-width: 1400px;}
        .block-container h2, .block-container h3 {margin-top: 1.3rem !important; margin-bottom: 0.75rem !important;}
        .stPlotlyChart {margin-top: 0.4rem; margin-bottom: 0.9rem;}
        [data-testid="stMetricValue"], [data-testid="stMetricDelta"] > div {
            white-space: normal !important; overflow: visible !important; text-overflow: clip !important;
        }
        .cp-kpi {
            background: #131924;
            border: 1px solid #1F2937;
            border-radius: 12px;
            padding: 13px 15px;
            margin-bottom: 10px;
            min-height: 110px;
        }
        .cp-kpi-title {font-size: 0.84rem; font-weight: 600; color: #94A3B8; margin-bottom: 6px; line-height: 1.25;}
        .cp-kpi-val {font-size: 1.28rem; font-weight: 700; color: #F8FAFC; line-height: 1.25; white-space: normal; word-break: break-word;}
        .cp-kpi-note {font-size: 0.79rem; margin-top: 7px; line-height: 1.35; white-space: normal; word-break: break-word;}
        .cp-card {
            background: #131924;
            border: 1px solid #1F2937;
            border-radius: 14px;
            padding: 16px 18px;
            margin-bottom: 12px;
        }
        .cp-title {font-size: 0.95rem; font-weight: 600; color: #94A3B8; margin-bottom: 4px;}
        .cp-price {font-size: 1.75rem; font-weight: 700; color: #F8FAFC; line-height: 1.15;}
        .cp-sub {font-size: 0.83rem; color: #94A3B8; margin-top: 10px; line-height: 1.45;}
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
    rows = list(db["macro_daily"].find({}, {"_id": 0}).sort("date", -1).limit(45))
    latest: dict[str, Any] = {}
    for key in ("DFEDTARU", "VIXCLS", "DTWEXBGS", "T10Y2Y", "BAMLH0A0HYM2", "DGS10", "WALCL", "M2SL"):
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
    """Fetch recent verified GDELT GKG headlines with URLs, FinBERT sentiment, and title deduplication."""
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
