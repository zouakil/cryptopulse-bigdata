"""GDELT 2.0 GKG 15-minute client (clean PageTitle matching, coin tagging, Bronze v2 cache)."""
from __future__ import annotations

import html
import io
import logging
import re
import sys
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.common.hdfs_bronze import load_cached_json, save_bronze_json  # noqa: E402

GKG_BASE = "http://data.gdeltproject.org/gdeltv2"
LASTUPDATE_URL = f"{GKG_BASE}/lastupdate.txt"
CACHE_DIR = "gdelt_gkg_v2"
PAGE_TITLE_RE = re.compile(r"<PAGE_TITLE>(.*?)</PAGE_TITLE>", re.IGNORECASE | re.DOTALL)

log = logging.getLogger("gdelt_client")
_thread_local = threading.local()

MACRO_TERMS = (
    "econ_inflation",
    "econ_interest_rates",
    "econ_centralbank",
    "econ_unemployment",
    "epu_monetary",
    "inflation",
    "consumer-price",
    "consumer price",
    "producer-price",
    "pce-price",
    "federal-reserve",
    "federal reserve",
    "fomc",
    "jerome-powell",
    "nonfarm",
    "payrolls",
    "interest-rate",
    "interest rate",
    "rate-cut",
    "rate-hike",
    "treasury-yield",
)

COIN_PATTERNS: dict[str, re.Pattern[str]] = {
    "BTCUSDT": re.compile(r"\b(bitcoin|btc)\b|spot-bitcoin|econ_bitcoin", re.IGNORECASE),
    "ETHUSDT": re.compile(r"\b(ethereum|ether)\b|spot-ether", re.IGNORECASE),
    "SOLUSDT": re.compile(r"\bsolana\b(?!\s+beach)", re.IGNORECASE),
}

CRYPTO_TERMS = (
    "bitcoin",
    "ethereum",
    "solana",
    "cryptocurrency",
    "crypto",
    "econ_bitcoin",
    "blockchain",
    "stablecoin",
    "digital-asset",
)


def _get_session() -> requests.Session:
    sess = getattr(_thread_local, "session", None)
    if sess is None:
        sess = requests.Session()
        adapter = requests.adapters.HTTPAdapter(pool_connections=24, pool_maxsize=24)
        sess.mount("http://", adapter)
        sess.mount("https://", adapter)
        _thread_local.session = sess
    return sess


def _extract_page_title(extras_xml: str) -> str:
    match = PAGE_TITLE_RE.search(extras_xml or "")
    if not match:
        return ""
    title = html.unescape(match.group(1))
    return re.sub(r"\s+", " ", title).strip()


def _parse_gkg_zip(content: bytes, ts_utc: datetime) -> dict[str, Any]:
    """Parse macro/crypto timelines and top clickable article headlines from one GKG zip."""
    with zipfile.ZipFile(io.BytesIO(content)) as archive:
        lines = archive.read(archive.namelist()[0]).decode("utf-8", errors="replace").splitlines()

    total_rows = len(lines)
    macro_tones: list[float] = []
    crypto_tones: list[float] = []
    articles_by_url: dict[str, dict[str, Any]] = {}

    for line in lines:
        cols = line.split("\t")
        if len(cols) < 16:
            continue

        domain = cols[3].strip().lower()
        url = cols[4].strip()
        themes = cols[7].lower()
        orgs = cols[13].lower() if len(cols) > 13 else ""
        page_title = _extract_page_title(cols[26] if len(cols) > 26 else "")

        # Match only URL, Themes, Organizations, and extracted PAGE_TITLE (excludes <PAGE_LINKS> footer noise).
        haystack = " ".join((url.lower(), themes, orgs, page_title.lower()))

        tone_val = None
        try:
            tone_val = float(cols[15].split(",")[0])
        except (ValueError, IndexError):
            pass

        is_macro = any(t in haystack for t in MACRO_TERMS)
        is_crypto = any(t in haystack for t in CRYPTO_TERMS)
        if not is_macro and not is_crypto:
            continue

        if is_macro:
            macro_tones.append(tone_val if tone_val is not None else 0.0)
        if is_crypto:
            crypto_tones.append(tone_val if tone_val is not None else 0.0)

        if page_title and len(page_title) >= 18 and url.startswith(("http://", "https://")) and url not in articles_by_url:
            title_or_url = f"{page_title} {url}"
            coins = [sym for sym, pat in COIN_PATTERNS.items() if pat.search(title_or_url)]
            if is_macro:
                coins.append("MACRO")
            articles_by_url[url] = {
                "url": url,
                "title": page_title[:240],
                "domain": domain,
                "tone": round(tone_val, 3) if tone_val is not None else None,
                "category": "crypto" if is_crypto else "macro",
                "coins": coins or (["CRYPTO"] if is_crypto else ["MACRO"]),
                "published_at": ts_utc.isoformat(),
            }

    # Keep crypto-focused and macro-focused titles balanced up to 30 articles per 15m slice.
    all_arts = list(articles_by_url.values())
    crypto_arts = [a for a in all_arts if a["category"] == "crypto"][:20]
    macro_arts = [a for a in all_arts if a["category"] == "macro"][:10]

    return {
        "timestamp": ts_utc.isoformat(),
        "total_articles": total_rows,
        "macro_count": len(macro_tones),
        "macro_tone": round(sum(macro_tones) / len(macro_tones), 4) if macro_tones else None,
        "crypto_count": len(crypto_tones),
        "crypto_tone": round(sum(crypto_tones) / len(crypto_tones), 4) if crypto_tones else None,
        "articles": crypto_arts + macro_arts,
    }


def _summary_to_docs(summary: dict[str, Any], aligned: datetime) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    total = max(int(summary.get("total_articles", 0)), 1)
    now = datetime.now(timezone.utc)
    timeline = [
        {
            "query_group": "macro_anticipation",
            "timestamp": aligned,
            "article_count": int(summary["macro_count"]),
            "norm_total": total,
            "share_pct": round(summary["macro_count"] / total * 100.0, 6),
            "avg_tone": summary.get("macro_tone"),
            "ingested_at": now,
        },
        {
            "query_group": "crypto_reaction",
            "timestamp": aligned,
            "article_count": int(summary["crypto_count"]),
            "norm_total": total,
            "share_pct": round(summary["crypto_count"] / total * 100.0, 6),
            "avg_tone": summary.get("crypto_tone"),
            "ingested_at": now,
        },
    ]
    articles = [
        {
            "url": a["url"],
            "title": a["title"],
            "domain": a.get("domain", ""),
            "tone": a.get("tone"),
            "category": a.get("category", "crypto"),
            "coins": a.get("coins", []),
            "published_at": aligned,
            "ingested_at": now,
        }
        for a in summary.get("articles", [])
    ]
    return timeline, articles


def fetch_gkg_bucket(
    ts_utc: datetime,
    upload_hdfs: bool = False,
    retries: int = 2,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Fetch & parse one 15-minute GKG bucket into Silver timeline rows and clean article rows."""
    aligned = ts_utc.astimezone(timezone.utc).replace(
        minute=(ts_utc.minute // 15) * 15, second=0, microsecond=0
    )
    stamp = aligned.strftime("%Y%m%d%H%M%S")
    cache_rel = f"{CACHE_DIR}/{stamp}.json"

    summary = load_cached_json(cache_rel)
    if summary is None:
        url = f"{GKG_BASE}/{stamp}.gkg.csv.zip"
        sess = _get_session()
        for attempt in range(retries):
            try:
                resp = sess.get(url, timeout=20)
                if resp.status_code == 404:
                    return [], []
                resp.raise_for_status()
                if not resp.content.startswith(b"PK"):
                    raise zipfile.BadZipFile("Non-ZIP response (GDELT upload in progress)")
                summary = _parse_gkg_zip(resp.content, aligned)
                save_bronze_json(cache_rel, summary, upload_hdfs=upload_hdfs)
                break
            except (requests.RequestException, zipfile.BadZipFile) as exc:
                if attempt + 1 < retries:
                    time.sleep(1.5)
                    continue
                log.debug("GKG fetch skip %s: %s", stamp, exc)
                return [], []

    return _summary_to_docs(summary, aligned)


def fetch_buckets_parallel(
    timestamps: list[datetime],
    max_workers: int = 12,
    upload_hdfs: bool = False,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Fetch an arbitrary list of 15m-aligned UTC timestamps cleanly in parallel."""
    tl_rows: list[dict[str, Any]] = []
    art_rows: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        for tl, arts in pool.map(lambda b: fetch_gkg_bucket(b, upload_hdfs=upload_hdfs), timestamps):
            tl_rows.extend(tl)
            art_rows.extend(arts)
    return tl_rows, art_rows


def fetch_window_15m(
    start_utc: datetime,
    end_utc: datetime,
    max_workers: int = 12,
    upload_hdfs: bool = False,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Fetch all 15-minute GKG buckets inside [start_utc, end_utc] in parallel."""
    cur = start_utc.astimezone(timezone.utc).replace(
        minute=(start_utc.minute // 15) * 15, second=0, microsecond=0
    )
    end_aligned = end_utc.astimezone(timezone.utc)
    buckets: list[datetime] = []
    while cur <= end_aligned:
        buckets.append(cur)
        cur += timedelta(minutes=15)
    return fetch_buckets_parallel(buckets, max_workers=max_workers, upload_hdfs=upload_hdfs)


def fetch_latest_live_gkg() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Fetch the latest published 15-minute GKG slice via lastupdate.txt, falling back -15m if mid-upload."""
    text = requests.get(LASTUPDATE_URL, timeout=15).text
    gkg_urls = [line.split()[-1] for line in text.splitlines() if line.endswith("gkg.csv.zip")]
    if not gkg_urls:
        return [], []
    fname = gkg_urls[0].rsplit("/", 1)[-1]
    stamp = fname.split(".")[0]
    ts_utc = datetime.strptime(stamp, "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
    tl, arts = fetch_gkg_bucket(ts_utc, upload_hdfs=False, retries=2)
    if not tl:
        tl, arts = fetch_gkg_bucket(ts_utc - timedelta(minutes=15), upload_hdfs=False, retries=2)
    return tl, arts
