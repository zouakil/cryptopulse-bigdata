"""FRED API + Federal Reserve FOMC Calendar client (Bronze raw + Silver normalized events)."""
from __future__ import annotations

import os
import re
import time
from datetime import date, datetime, time as dtime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv

import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.common.hdfs_bronze import save_bronze_json  # noqa: E402

load_dotenv()

FRED_BASE = "https://api.stlouisfed.org/fred"
FRED_API_KEY = os.getenv("FRED_API_KEY", "")
NY_TZ = ZoneInfo("America/New_York")

MONTHS = {
    "january": 1, "february": 2, "march": 3, "april": 4, "may": 5, "june": 6,
    "july": 7, "august": 8, "september": 9, "october": 10, "november": 11, "december": 12,
}

SERIES_IDS = (
    "CPIAUCSL",     # Headline CPI Index (monthly)
    "CPILFESL",     # Core CPI Index (monthly)
    "PCEPI",        # Headline PCE Price Index (monthly)
    "PCEPILFE",     # Core PCE Price Index (monthly)
    "PPIACO",       # Producer Price Index All Commodities (monthly)
    "PAYEMS",       # Total Nonfarm Payrolls, thousands (monthly)
    "UNRATE",       # Unemployment Rate % (monthly)
    "DFEDTARU",     # Fed Funds Target Range Upper Limit % (daily)
    "DFEDTARL",     # Fed Funds Target Range Lower Limit % (daily)
    "DFF",          # Effective Fed Funds Rate % (daily)
    "DGS10",        # 10-Year US Treasury Yield % (daily)
    "DGS2",         # 2-Year US Treasury Yield % (daily)
    "T10Y2Y",       # 10Y-2Y Treasury Spread % (daily)
    "VIXCLS",       # CBOE VIX Volatility Index (daily)
    "DTWEXBGS",     # Trade-Weighted Broad US Dollar Index (daily)
    "BAMLH0A0HYM2", # ICE BofA US High Yield Credit Spread % (daily)
    "WALCL",        # Fed Balance Sheet Total Assets $M (weekly)
    "M2SL",         # US M2 Money Supply $B (monthly)
)


def _fred_get(endpoint: str, params: dict[str, Any]) -> dict[str, Any]:
    if not FRED_API_KEY:
        raise RuntimeError("FRED_API_KEY is missing in environment / .env")
    query = {**params, "api_key": FRED_API_KEY, "file_type": "json"}
    last_err: Exception | None = None
    for attempt in range(3):
        try:
            resp = requests.get(f"{FRED_BASE}/{endpoint}", params=query, timeout=30)
            if resp.status_code in (429, 500, 502, 503, 504) and attempt < 2:
                time.sleep(1.5 * (attempt + 1))
                continue
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException as exc:
            last_err = exc
            if attempt < 2:
                time.sleep(1.5 * (attempt + 1))
    assert last_err is not None
    raise last_err


def ny_to_utc(day: date, hour: int, minute: int) -> datetime:
    """Convert an America/New_York wall-clock release time to UTC (DST-aware)."""
    return datetime.combine(day, dtime(hour, minute), tzinfo=NY_TZ).astimezone(timezone.utc)


def fetch_release_dates(release_id: int, start_date: str, end_date: str) -> list[date]:
    """Fetch FRED release calendar dates between start_date and end_date (inclusive)."""
    raw = _fred_get(
        "release/dates",
        {
            "release_id": release_id,
            "realtime_start": start_date,
            "realtime_end": end_date,
            "include_release_dates_with_no_data": "true",
            "sort_order": "asc",
            "limit": 1000,
        },
    )
    save_bronze_json(f"fred/release_dates_{release_id}.json", raw)
    dates: list[date] = []
    for item in raw.get("release_dates", []):
        d_str = item.get("date")
        if not d_str:
            continue
        if start_date <= d_str <= end_date:
            dates.append(date.fromisoformat(d_str))
    return sorted(set(dates))


def fetch_series(series_id: str, start_date: str) -> list[tuple[date, float]]:
    """Fetch numeric observations for one FRED series from start_date onward."""
    raw = _fred_get(
        "series/observations",
        {
            "series_id": series_id,
            "observation_start": start_date,
            "sort_order": "asc",
            "limit": 10000,
        },
    )
    save_bronze_json(f"fred/series_{series_id}.json", raw)
    rows: list[tuple[date, float]] = []
    for obs in raw.get("observations", []):
        val_str = obs.get("value", ".")
        if val_str in (".", "", None):
            continue
        rows.append((date.fromisoformat(obs["date"]), float(val_str)))
    return rows


def _parse_meeting_end_date(year: int, month_text: str, day_text: str) -> date | None:
    """Resolve Fed meeting ranges like '27-28' or 'April/May 30-1' into the decision date."""
    m_clean = re.sub(r"[^a-zA-Z/]", " ", month_text).strip().lower().split()
    if not m_clean:
        return None
    parts = m_clean[0].split("/")
    end_month = MONTHS.get(parts[-1])
    if end_month is None:
        return None
    nums = re.findall(r"\d+", day_text)
    if not nums:
        return None
    end_day = int(nums[-1])
    return date(year, end_month, end_day)


def fetch_fomc_dates(start_year: int = 2017, end_year: int = 2026) -> list[tuple[date, bool]]:
    """Fetch official FOMC rate decision dates as (decision_date, is_unscheduled)."""
    results: dict[date, bool] = {}

    # 1. Main calendar page (2021+) parsed cleanly with BeautifulSoup
    cal_html = requests.get(
        "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm", timeout=20
    ).text
    save_bronze_json("fred/fomccalendars_html_meta.json", {"length": len(cal_html)})

    soup = BeautifulSoup(cal_html, "html.parser")
    for panel in soup.select("div.panel"):
        heading = panel.select_one("div.panel-heading, h4")
        if not heading:
            continue
        ym = re.search(r"(\d{4})\s+FOMC Meetings", heading.get_text(" ", strip=True))
        if not ym:
            continue
        yr = int(ym.group(1))
        if yr < start_year or yr > end_year:
            continue
        for row in panel.select("div.fomc-meeting"):
            text_flat = row.get_text(" ", strip=True).lower()
            if "cancelled" in text_flat or "notation vote" in text_flat:
                continue
            unscheduled = "unscheduled" in text_flat
            stmt_link = row.find("a", href=re.compile(r"monetary(\d{8})a\.htm"))
            if stmt_link:
                m = re.search(r"monetary(\d{8})a\.htm", stmt_link["href"])
                if m:
                    d_str = m.group(1)
                    results[date(int(d_str[:4]), int(d_str[4:6]), int(d_str[6:8]))] = unscheduled
                    continue
            m_div = row.select_one(".fomc-meeting__month")
            d_div = row.select_one(".fomc-meeting__date")
            if m_div and d_div:
                parsed = _parse_meeting_end_date(yr, m_div.get_text(" ", strip=True), d_div.get_text(" ", strip=True))
                if parsed is not None:
                    results[parsed] = unscheduled

    # 2. Historical pages (2019-2020)
    for yr in range(start_year, min(2021, end_year + 1)):
        hist_url = f"https://www.federalreserve.gov/monetarypolicy/fomchistorical{yr}.htm"
        hist_html = requests.get(hist_url, timeout=20).text
        for h5 in re.findall(r"<h5[^>]*>(.*?)</h5>", hist_html, re.S):
            title = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", h5)).strip()
            low = title.lower()
            if "meeting" not in low or "cancelled" in low or "notation vote" in low:
                continue
            unscheduled = "unscheduled" in low
            m = re.match(r"([A-Za-z/]+)\s+([\d-]+)", title)
            if m:
                parsed = _parse_meeting_end_date(yr, m.group(1), m.group(2))
                if parsed is not None:
                    results[parsed] = unscheduled

    return sorted(results.items())


def _latest_on_or_before(series: list[tuple[date, float]], target: date) -> tuple[date, float] | None:
    best = None
    for obs_date, val in series:
        if obs_date <= target:
            best = (obs_date, val)
        else:
            break
    return best


def _previous_obs(series: list[tuple[date, float]], target_obs_date: date) -> float | None:
    prev = None
    for obs_date, val in series:
        if obs_date >= target_obs_date:
            return prev
        prev = val
    return prev


def _build_inflation_events(
    rel_dates: list[date],
    price_series: list[tuple[date, float]],
    core_series: list[tuple[date, float]] | None,
    event_type: str,
    source: str,
    now: datetime,
) -> list[dict]:
    """Build normalized MoM/YoY/surprise macro events for CPI, PCE, or PPI (08:30 ET)."""
    out: list[dict] = []
    for rel_date in rel_dates:
        t0 = ny_to_utc(rel_date, 8, 30)
        if t0 > now:
            continue
        ref_month = (rel_date.replace(day=1) - timedelta(days=1)).replace(day=1)
        cur = _latest_on_or_before(price_series, ref_month)
        prev = _previous_obs(price_series, cur[0]) if cur else None
        yoy_ref = _latest_on_or_before(price_series, date(ref_month.year - 1, ref_month.month, 1)) if cur else None
        core_cur = _latest_on_or_before(core_series, ref_month) if core_series else None
        core_prev = _previous_obs(core_series, core_cur[0]) if (core_series and core_cur) else None

        mom_pct = ((cur[1] - prev) / prev * 100.0) if (cur and prev) else None
        yoy_pct = ((cur[1] - yoy_ref[1]) / yoy_ref[1] * 100.0) if (cur and yoy_ref and yoy_ref[1]) else None
        core_mom_pct = ((core_cur[1] - core_prev) / core_prev * 100.0) if (core_cur and core_prev) else None
        prev_mom_pct = None
        if cur and prev:
            prev2 = _previous_obs(price_series, date(cur[0].year, cur[0].month, 1))
            if prev2:
                prev_mom_pct = (prev - prev2) / prev2 * 100.0

        delta = (mom_pct - prev_mom_pct) if (mom_pct is not None and prev_mom_pct is not None) else None
        out.append({
            "event_type": event_type,
            "event_date": rel_date.isoformat(),
            "t0_utc": t0,
            "ny_time": "08:30",
            "value": round(mom_pct, 4) if mom_pct is not None else None,
            "yoy_pct": round(yoy_pct, 4) if yoy_pct is not None else None,
            "core_mom_pct": round(core_mom_pct, 4) if core_mom_pct is not None else None,
            "delta": round(delta, 4) if delta is not None else None,
            "direction": "hotter" if (delta or 0) > 0.05 else ("cooler" if (delta or 0) < -0.05 else "inline"),
            "is_unscheduled": False,
            "source": source,
            "ingested_at": now,
        })
    return out


def build_macro_events(start_date: str = "2017-08-01", end_date: str | None = None) -> tuple[list[dict], dict[str, list[tuple[date, float]]]]:
    """Fetch and normalize all CPI, PCE, PPI, NFP, and FOMC events + macro series."""
    now = datetime.now(timezone.utc)
    if end_date is None:
        end_date = now.date().isoformat()

    series_start = f"{int(start_date[:4]) - 1}-01-01"
    series_map = {sid: fetch_series(sid, series_start) for sid in SERIES_IDS}

    cpi_dates = fetch_release_dates(10, start_date, end_date)
    pce_dates = fetch_release_dates(54, start_date, end_date)
    ppi_dates = fetch_release_dates(46, start_date, end_date)
    nfp_dates = fetch_release_dates(50, start_date, end_date)
    fomc_dates = fetch_fomc_dates(int(start_date[:4]), int(end_date[:4]))

    events: list[dict] = []

    # 1. CPI, PCE & PPI Inflation releases (08:30 America/New_York)
    events.extend(_build_inflation_events(cpi_dates, series_map["CPIAUCSL"], series_map["CPILFESL"], "CPI", "FRED:release_10", now))
    events.extend(_build_inflation_events(pce_dates, series_map["PCEPI"], series_map["PCEPILFE"], "PCE", "FRED:release_54", now))
    events.extend(_build_inflation_events(ppi_dates, series_map["PPIACO"], None, "PPI", "FRED:release_46", now))

    # 2. Employment / NFP releases (08:30 America/New_York)
    payems = series_map["PAYEMS"]
    unrate = series_map["UNRATE"]
    for rel_date in nfp_dates:
        t0 = ny_to_utc(rel_date, 8, 30)
        if t0 > now:
            continue
        ref_month = (rel_date.replace(day=1) - timedelta(days=1)).replace(day=1)
        cur = _latest_on_or_before(payems, ref_month)
        prev = _previous_obs(payems, cur[0]) if cur else None
        nfp_k = (cur[1] - prev) if (cur and prev is not None) else None
        prev2 = _previous_obs(payems, cur[0] - timedelta(days=20)) if cur else None
        prior_nfp_k = (prev - prev2) if (prev is not None and prev2 is not None) else None
        u_cur = _latest_on_or_before(unrate, ref_month)
        delta = (nfp_k - prior_nfp_k) if (nfp_k is not None and prior_nfp_k is not None) else None
        events.append({
            "event_type": "NFP",
            "event_date": rel_date.isoformat(),
            "t0_utc": t0,
            "ny_time": "08:30",
            "value": round(nfp_k, 1) if nfp_k is not None else None,
            "unemployment_rate": u_cur[1] if u_cur else None,
            "delta": round(delta, 1) if delta is not None else None,
            "direction": "strong" if (delta or 0) > 25 else ("weak" if (delta or 0) < -25 else "inline"),
            "is_unscheduled": False,
            "source": "FRED:release_50",
            "ingested_at": now,
        })

    # 3. FOMC Rate Decisions (14:00 America/New_York, DFEDTARU effective next day)
    dfedtaru = series_map["DFEDTARU"]
    for rel_date, unscheduled in fomc_dates:
        if rel_date < date.fromisoformat(start_date) or rel_date > date.fromisoformat(end_date):
            continue
        # Emergency Sunday March 15, 2020 cut was announced at 17:00 ET (21:00 UTC)
        ny_h, ny_m = (17, 0) if rel_date == date(2020, 3, 15) else ((10, 0) if rel_date == date(2020, 3, 3) else (14, 0))
        t0 = ny_to_utc(rel_date, ny_h, ny_m)
        if t0 > now:
            continue
        before = _latest_on_or_before(dfedtaru, rel_date)
        after = _latest_on_or_before(dfedtaru, rel_date + timedelta(days=2))
        rate_bps = round((after[1] - before[1]) * 100) if (before and after) else 0
        events.append({
            "event_type": "FOMC",
            "event_date": rel_date.isoformat(),
            "t0_utc": t0,
            "ny_time": f"{ny_h:02d}:{ny_m:02d}",
            "value": after[1] if after else (before[1] if before else None),
            "delta": float(rate_bps),
            "direction": "hike" if rate_bps > 0 else ("cut" if rate_bps < 0 else "hold"),
            "is_unscheduled": unscheduled,
            "source": "FED:fomc+FRED:DFEDTARU",
            "ingested_at": now,
        })

    events.sort(key=lambda e: e["t0_utc"])
    return events, series_map
