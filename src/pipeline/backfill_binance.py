"""Backfill historical 1-minute candles from public Binance archives.

Uses monthly zip archives (`data/spot/monthly/klines/...`) for completed months
and daily zip archives (`data/spot/daily/klines/...`) for the current month.
Saves a raw Bronze ingestion manifest to HDFS and writes cleaned Silver candles
to MongoDB `cryptopulse.prix_crypto` (idempotent via unique index).

Usage:
    python src/backfill_binance.py --start-date 2019-01-01
    python src/backfill_binance.py --days 90 --symbols BTCUSDT,ETHUSDT
"""
from __future__ import annotations

import argparse
import csv
import io
import math
import os
import sys
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv
from pymongo import ASCENDING, MongoClient
from pymongo.errors import BulkWriteError

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.common.hdfs_bronze import save_bronze_json  # noqa: E402

load_dotenv()

MONTHLY_URL = "https://data.binance.vision/data/spot/monthly/klines"
DAILY_URL = "https://data.binance.vision/data/spot/daily/klines"
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "cryptopulse")
SYMBOLS = [
    s.strip().upper()
    for s in os.getenv("SYMBOLS", "btcusdt,ethusdt,solusdt").split(",")
    if s.strip()
]

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
CHUNK_SIZE = 20000


def to_datetime(ts: int) -> datetime:
    """Handle milliseconds (older archives) and microseconds (2025+ archives)."""
    if ts > 10**14:
        return EPOCH + timedelta(microseconds=ts)
    return EPOCH + timedelta(milliseconds=ts)


def fetch_zip(url: str, label: str) -> bytes | None:
    """Download one archive zip with retries; return None on 404."""
    for attempt in range(3):
        try:
            response = requests.get(url, timeout=90)
            if response.status_code == 404:
                return None
            response.raise_for_status()
            return response.content
        except requests.RequestException as exc:
            print(f"  ! {label} attempt {attempt + 1} failed: {exc}", flush=True)
            time.sleep(2**attempt)
    return None


def parse_zip(content: bytes, symbol: str) -> list[dict]:
    """Parse one Binance kline CSV zip into Silver MongoDB documents."""
    now = datetime.now(timezone.utc)
    docs: list[dict] = []
    with zipfile.ZipFile(io.BytesIO(content)) as archive:
        with archive.open(archive.namelist()[0]) as handle:
            for row in csv.reader(io.TextIOWrapper(handle, encoding="utf-8")):
                if not row or not row[0].isdigit():
                    continue
                open_, high, low, close = (float(row[i]) for i in (1, 2, 3, 4))
                docs.append(
                    {
                        "symbol": symbol,
                        "interval": "1m",
                        "open_time": to_datetime(int(row[0])),
                        "close_time": to_datetime(int(row[6])),
                        "open": open_,
                        "high": high,
                        "low": low,
                        "close": close,
                        "volume": float(row[5]),
                        "quote_volume": float(row[7]),
                        "trades": int(row[8]),
                        "taker_buy_volume": float(row[9]),
                        "ret_1m": math.log(close / open_) if open_ > 0 and close > 0 else None,
                        "range_pct": (high - low) / open_ if open_ > 0 else None,
                        "event_time": None,
                        "ingested_at": now,
                        "processed_at": now,
                        "source": "archive",
                    }
                )
    return docs


def insert_docs(collection, docs: list[dict]) -> int:
    """Insert in chunks; duplicate key errors (11000) are ignored."""
    inserted = 0
    for start in range(0, len(docs), CHUNK_SIZE):
        chunk = docs[start : start + CHUNK_SIZE]
        try:
            result = collection.insert_many(chunk, ordered=False)
            inserted += len(result.inserted_ids)
        except BulkWriteError as exc:
            errors = exc.details.get("writeErrors", [])
            if any(error.get("code") != 11000 for error in errors):
                raise
            inserted += exc.details.get("nInserted", 0)
    return inserted


def iter_months(start_day: date, current_month_first: date) -> list[tuple[int, int]]:
    """Completed (year, month) tuples from start_day up to before current_month_first."""
    months: list[tuple[int, int]] = []
    year, month = start_day.year, start_day.month
    while (year, month) < (current_month_first.year, current_month_first.month):
        months.append((year, month))
        if month == 12:
            year, month = year + 1, 1
        else:
            month += 1
    return months


def main() -> None:
    parser = argparse.ArgumentParser(description="Backfill Binance 1m candles into MongoDB")
    parser.add_argument("--days", type=int, default=90, help="past days when --start-date is omitted")
    parser.add_argument("--start-date", default="2017-08-01", help="inclusive UTC start YYYY-MM-DD (default Binance genesis)")
    parser.add_argument("--end-date", default=None, help="inclusive UTC end YYYY-MM-DD (default yesterday)")
    parser.add_argument("--symbols", default=None, help="comma-separated symbols (default .env)")
    args = parser.parse_args()

    symbols = (
        [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
        if args.symbols
        else SYMBOLS
    )
    today = datetime.now(timezone.utc).date()
    start_day = (
        date.fromisoformat(args.start_date)
        if args.start_date
        else today - timedelta(days=args.days)
    )
    yesterday = min(date.fromisoformat(args.end_date), today - timedelta(days=1)) if args.end_date else today - timedelta(days=1)

    collection = MongoClient(MONGO_URI)[MONGO_DB]["prix_crypto"]
    collection.create_index(
        [("symbol", ASCENDING), ("open_time", ASCENDING)],
        unique=True,
        name="uniq_symbol_open_time",
    )

    current_month_first = today.replace(day=1)
    end_month_bound = (yesterday.replace(day=1) + timedelta(days=32)).replace(day=1)
    months_limit = min(current_month_first, end_month_bound)
    months = iter_months(start_day, months_limit)
    daily_start = max(start_day, current_month_first)
    days = (
        [daily_start + timedelta(days=i) for i in range((yesterday - daily_start).days + 1)]
        if daily_start <= yesterday
        else []
    )

    print(
        f"Backfill: {start_day} -> {yesterday} ({len(months)} months + {len(days)} days) "
        f"x {len(symbols)} symbols -> {MONGO_DB}.prix_crypto",
        flush=True,
    )

    manifest_entries: list[dict] = []
    total_inserted = 0

    for symbol in symbols:
        # 1. Monthly archives (fast bulk history)
        def _download_month(ym: tuple[int, int]) -> tuple[str, bytes | None]:
            y, m = ym
            tag = f"{y:04d}-{m:02d}"
            url = f"{MONTHLY_URL}/{symbol}/1m/{symbol}-1m-{tag}.zip"
            return tag, fetch_zip(url, f"{symbol} {tag}")

        with ThreadPoolExecutor(max_workers=4) as pool:
            for tag, content in pool.map(_download_month, months):
                if content is None:
                    continue
                docs = parse_zip(content, symbol)
                if start_day.day != 1 and tag == f"{start_day.year:04d}-{start_day.month:02d}":
                    cutoff = datetime(start_day.year, start_day.month, start_day.day, tzinfo=timezone.utc)
                    docs = [d for d in docs if d["open_time"] >= cutoff]
                ins = insert_docs(collection, docs)
                total_inserted += ins
                manifest_entries.append(
                    {"symbol": symbol, "period": tag, "kind": "monthly", "rows": len(docs), "inserted": ins}
                )
                print(f"  {symbol} {tag}  rows={len(docs)} inserted={ins}", flush=True)

        # 2. Daily archives for the current partial month
        with ThreadPoolExecutor(max_workers=4) as pool:
            daily_contents = list(
                pool.map(
                    lambda d: (
                        d.isoformat(),
                        fetch_zip(f"{DAILY_URL}/{symbol}/1m/{symbol}-1m-{d.isoformat()}.zip", f"{symbol} {d}"),
                    ),
                    days,
                )
            )
        for day_str, content in daily_contents:
            if content is None:
                continue
            docs = parse_zip(content, symbol)
            ins = insert_docs(collection, docs)
            total_inserted += ins
            manifest_entries.append(
                {"symbol": symbol, "period": day_str, "kind": "daily", "rows": len(docs), "inserted": ins}
            )
            print(f"  {symbol} {day_str}  rows={len(docs)} inserted={ins}", flush=True)

    save_bronze_json(
        f"binance/backfill_manifest_{today.isoformat()}.json",
        {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "start_date": start_day.isoformat(),
            "end_date": yesterday.isoformat(),
            "symbols": symbols,
            "total_inserted": total_inserted,
            "files": manifest_entries,
        },
    )
    print(f"Done. Inserted {total_inserted} documents.", flush=True)


if __name__ == "__main__":
    main()
