"""CryptoPulse — Everyday-investor English Market Intelligence dashboard."""
from __future__ import annotations

import sys
from pathlib import Path

import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.dashboard.shared import format_age, get_db, inject_theme_css  # noqa: E402
from src.dashboard.views.macro_news_sync import render_macro_news_sync  # noqa: E402
from src.dashboard.views.overview import render_overview  # noqa: E402
from src.dashboard.views.valuation_ai import render_valuation_ai  # noqa: E402

st.set_page_config(
    page_title="CryptoPulse",
    layout="wide",
    initial_sidebar_state="collapsed",
)
inject_theme_css()

latest_live = get_db().live_metrics.find_one({}, {"_id": 0, "window_end": 1}, sort=[("window_end", -1)])
updated_txt = f"Updated {format_age(latest_live['window_end'])}" if latest_live else "Connecting to live stream..."

h_left, h_right = st.columns([3, 1])
with h_left:
    st.markdown("## CryptoPulse")
    st.caption(
        "Live market health, FinBERT news sentiment, historical price context, and Chronos-2 AI forecasts "
        "for Bitcoin, Ethereum & Solana — informational only, not financial advice."
    )
with h_right:
    st.markdown(
        f'<div style="text-align:right;padding-top:16px;color:#94A3B8;font-size:0.85rem;">● {updated_txt}</div>',
        unsafe_allow_html=True,
    )

tab_overview, tab_value, tab_macro = st.tabs(
    ["Market Overview", "Historical Context & AI Outlook", "Economy, News & Sync"]
)


@st.fragment(run_every=20)
def _overview_fragment() -> None:
    render_overview()


with tab_overview:
    _overview_fragment()

with tab_value:
    render_valuation_ai()

with tab_macro:
    render_macro_news_sync()
