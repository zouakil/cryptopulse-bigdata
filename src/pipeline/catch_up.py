"""Catch-up: fill every missing minute of the last N days, through Kafka.

For every crypto:
  1. list the candles stored in MongoDB (prix_crypto) over the last --max-days days
  2. find ALL the minutes without a candle (a night off, a crash, a brand-new crypto...),
     not only the ones after the last stored candle
  3. download those closed 1-minute candles from the Binance REST API
  4. publish them to the Kafka topic `price`, in chronological order across all cryptos,
     with exactly the same message format as the live producer

The Spark consumer then does the rest (clean, deduplicate, upsert, live metrics),
as if the candles had arrived live. Run it every time you start the project.
It is safe to run twice: when nothing is missing, nothing is published.

Limits:
  - only the last --max-days days are checked (default 7). For older days use the
    archive files:  python src/backfill_binance.py --days N
  - the Spark consumer must run with DEDUP_WATERMARK longer than --max-days
    (8 days by default), otherwise it would drop the oldest replayed candles as "late".

Usage:
    python src/catch_up.py                  # checks the last 7 days
    python src/catch_up.py --max-days 3
"""
import argparse
import json
import logging
import os
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from confluent_kafka import Producer
from dotenv import load_dotenv
from pymongo import MongoClient

load_dotenv()

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC_PRICE", "price")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "cryptopulse")
SYMBOLS = [
    s.strip().upper()
    for s in os.getenv(
        "SYMBOLS",
        "btcusdt,ethusdt,solusdt",
    ).split(",")
    if s.strip()
]

REST_URL = "https://api.binance.com/api/v3/klines"
LIMIT = 1000            # maximum candles per REST call (about 16.7 hours)
MINUTE_MS = 60_000

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("catch_up")


def missing_ranges(collection, symbol, first_minute, last_minute):
    """Minutes without a stored candle between first_minute and last_minute (inclusive).

    Returns a list of (first_missing_minute, last_missing_minute) runs, where a minute is
    the number of minutes since the epoch."""
    cursor = collection.find(
        {"symbol": symbol, "open_time": {"$gte": first_minute, "$lte": last_minute}},
        {"_id": 0, "open_time": 1},
    )
    stored = {
        int(doc["open_time"].replace(tzinfo=timezone.utc).timestamp()) // 60 for doc in cursor
    }
    first = int(first_minute.timestamp()) // 60
    last = int(last_minute.timestamp()) // 60

    ranges, run_start = [], None
    for minute in range(first, last + 1):
        if minute not in stored:
            if run_start is None:
                run_start = minute
        elif run_start is not None:
            ranges.append((run_start, minute - 1))
            run_start = None
    if run_start is not None:
        ranges.append((run_start, last))
    return ranges


def get_json(params):
    """One REST call with retries (rate limit and network errors)."""
    for attempt in range(5):
        try:
            response = requests.get(REST_URL, params=params, timeout=30)
            if response.status_code in (418, 429):
                wait = int(response.headers.get("Retry-After", 10))
                log.warning("Rate limited, waiting %s s", wait)
                time.sleep(wait)
                continue
            response.raise_for_status()
            return response.json()
        except requests.RequestException as exc:
            log.warning("REST call failed (%s), attempt %d/5", exc, attempt + 1)
            time.sleep(2**attempt)
    raise RuntimeError(f"Binance REST API unreachable for {params['symbol']}")


def fetch_klines(symbol, start_ms, end_ms):
    """All candles opened between start_ms and end_ms (1000 per call)."""
    rows = []
    cursor = start_ms
    while cursor < end_ms:
        batch = get_json(
            {
                "symbol": symbol,
                "interval": "1m",
                "startTime": cursor,
                "endTime": end_ms,
                "limit": LIMIT,
            }
        )
        if not batch:
            break
        rows.extend(batch)
        cursor = int(batch[-1][0]) + MINUTE_MS
        if len(batch) < LIMIT:
            break
        time.sleep(0.2)
    return rows


def to_message(symbol, row, ingested_at):
    """REST row -> same JSON shape as the live producer (see binance_producer.py).
    REST columns: open_time, open, high, low, close, volume, close_time,
    quote_volume, trades, taker_buy_base, taker_buy_quote, ignore."""
    return {
        "symbol": symbol,
        "interval": "1m",
        "open_time": int(row[0]),
        "close_time": int(row[6]),
        "open": float(row[1]),
        "high": float(row[2]),
        "low": float(row[3]),
        "close": float(row[4]),
        "volume": float(row[5]),
        "quote_volume": float(row[7]),
        "trades": int(row[8]),
        "taker_buy_volume": float(row[9]),
        "event_time": int(row[6]),     # no event time in REST data: use the close time
        "ingested_at": ingested_at,
    }


def wait_for_consumer_catchup(
    db,
    symbols: list[str],
    target_minute: datetime,
    gap_start: datetime | None = None,
    gap_end: datetime | None = None,
    expected_candles: int | None = None,
    timeout_sec: int = 600,
) -> bool:
    """Block until consumer-price processes all replayed candles & live_metrics through target_minute."""
    deadline = time.time() + timeout_sec
    last_log = 0.0
    cutoff = target_minute - timedelta(minutes=2)
    while time.time() < deadline:
        live_lag = []
        price_lag = []
        for sym in symbols:
            p_doc = db["prix_crypto"].find_one({"symbol": sym}, {"_id": 0, "open_time": 1}, sort=[("open_time", -1)])
            m_doc = db["live_metrics"].find_one({"symbol": sym}, {"_id": 0, "window_end": 1}, sort=[("window_end", -1)])
            p_ts = p_doc["open_time"].replace(tzinfo=timezone.utc) if p_doc else None
            m_ts = m_doc["window_end"].replace(tzinfo=timezone.utc) if m_doc else None
            if p_ts is None or p_ts < cutoff:
                price_lag.append(f"{sym}:{p_ts.strftime('%m-%d %H:%M') if p_ts else 'none'}")
            if m_ts is None or m_ts < cutoff:
                live_lag.append(f"{sym}:{m_ts.strftime('%m-%d %H:%M') if m_ts else 'none'}")

        count_ok = True
        cur_count = None
        if gap_start is not None and gap_end is not None and expected_candles is not None:
            cur_count = db["prix_crypto"].count_documents(
                {"symbol": {"$in": symbols}, "open_time": {"$gte": gap_start, "$lte": gap_end}}
            )
            count_ok = cur_count >= expected_candles

        if not price_lag and not live_lag and count_ok:
            return True

        now_ts = time.time()
        if now_ts - last_log >= 6.0:
            cnt_msg = f" stored={cur_count}/{expected_candles}" if cur_count is not None else ""
            log.info(
                "Waiting for Spark consumer to finish catch-up%s (pending price=%s live_metrics=%s)...",
                cnt_msg,
                price_lag or "ready",
                live_lag or "ready",
            )
            last_log = now_ts
        time.sleep(2.0)

    log.warning("Timed out after %ss waiting for consumer-price catch-up.", timeout_sec)
    return False


def main() -> None:
    parser = argparse.ArgumentParser(description="Fill every missing minute through Kafka")
    parser.add_argument("--max-days", type=int, default=7, help="how many past days to check via REST/Kafka")
    parser.add_argument(
        "--auto-backfill",
        action="store_true",
        help="if offline gap exceeds --max-days, download older archive zips first before Kafka catch-up",
    )
    parser.add_argument("--wait", action="store_true", help="block until consumer-price computes live_metrics")
    parser.add_argument("--wait-timeout", type=int, default=600, help="seconds to wait for consumer-price")
    args = parser.parse_args()

    db = MongoClient(MONGO_URI)[MONGO_DB]
    collection = db["prix_crypto"]
    status = db["pipeline_status"]      # read by the dashboard to show the catch-up progress

    now = datetime.now(timezone.utc)
    now_ms = int(now.timestamp() * 1000)
    ingested_at = now.isoformat()
    # open time of the last candle that is already closed
    last_closed = now.replace(second=0, microsecond=0) - timedelta(minutes=1)

    # Check if any symbol was offline longer than (max_days - 1) days so we fill bulk archives first
    bulk_used = False
    if args.auto_backfill:
        oldest_tip: datetime | None = None
        for sym in SYMBOLS:
            latest = collection.find_one({"symbol": sym}, {"_id": 0, "open_time": 1}, sort=[("open_time", -1)])
            tip = latest["open_time"].replace(tzinfo=timezone.utc) if latest else datetime(2017, 8, 17, tzinfo=timezone.utc)
            if oldest_tip is None or tip < oldest_tip:
                oldest_tip = tip
        if oldest_tip is not None and (last_closed - oldest_tip) > timedelta(days=max(2, args.max_days - 2)):
            bulk_start = (oldest_tip - timedelta(days=1)).date().isoformat()
            bulk_end = (now.date() - timedelta(days=2)).isoformat()
            if bulk_start <= bulk_end:
                log.info("Long offline gap detected (since %s): backfilling archives %s -> %s...", oldest_tip.strftime("%Y-%m-%d %H:%M"), bulk_start, bulk_end)
                backfill_script = str(Path(__file__).resolve().parent / "backfill_binance.py")
                subprocess.run(
                    [sys.executable, backfill_script, "--start-date", bulk_start, "--end-date", bulk_end],
                    check=True,
                )
                bulk_used = True

    window_start = (now - timedelta(days=args.max_days)).replace(second=0, microsecond=0)

    log.info("Checking %d cryptos from %s to %s (UTC)",
             len(SYMBOLS), window_start.strftime("%Y-%m-%d %H:%M"), last_closed.strftime("%Y-%m-%d %H:%M"))

    items = []   # (open_time_ms, symbol, message)
    for symbol in SYMBOLS:
        ranges = missing_ranges(collection, symbol, window_start, last_closed)
        rows = []
        for first_minute, last_minute in ranges:
            start_ms = first_minute * MINUTE_MS
            end_ms = last_minute * MINUTE_MS + (MINUTE_MS - 1)
            rows.extend(
                r for r in fetch_klines(symbol, start_ms, end_ms)
                if start_ms <= int(r[0]) <= end_ms and int(r[6]) < now_ms   # closed candles only
            )
        if ranges:
            first_missing = datetime.fromtimestamp(ranges[0][0] * 60, tz=timezone.utc)
            log.info("%-9s %5d candles to fill in %d period(s), first missing: %s",
                     symbol, len(rows), len(ranges), first_missing.strftime("%Y-%m-%d %H:%M"))
        else:
            log.info("%-9s complete", symbol)
        items.extend((int(r[0]), symbol, to_message(symbol, r, ingested_at)) for r in rows)

    if not items:
        prev_st = status.find_one({"_id": "catch_up"})
        recent_pub = (
            prev_st
            and prev_st.get("state") == "published"
            and prev_st.get("published_at")
            and (now - prev_st["published_at"].replace(tzinfo=timezone.utc)) < timedelta(minutes=30)
        )
        if args.wait and recent_pub:
            wait_for_consumer_catchup(db, SYMBOLS, last_closed, timeout_sec=args.wait_timeout)
        status.update_one(
            {"_id": "catch_up"},
            {"$set": {"state": "up_to_date", "target": 0, "started_at": now, "bulk_used": bulk_used}},
            upsert=True,
        )
        log.info("Everything is up to date, nothing to publish.")
        return

    # Chronological order across ALL cryptos: the consumer sees them as a live stream.
    items.sort(key=lambda item: (item[0], item[1]))

    # Tell the dashboard what is coming, so it can show "catching up" with a progress bar.
    gap_start = datetime.fromtimestamp(items[0][0] / 1000, tz=timezone.utc)
    gap_end = datetime.fromtimestamp(items[-1][0] / 1000, tz=timezone.utc)
    existing = collection.count_documents(
        {"symbol": {"$in": SYMBOLS}, "open_time": {"$gte": gap_start, "$lte": gap_end}}
    )
    status.update_one(
        {"_id": "catch_up"},
        {
            "$set": {
                "state": "running",
                "target": len(items),
                "existing": existing,        # candles already stored inside that period
                "symbols": SYMBOLS,
                "gap_start": gap_start,
                "gap_end": gap_end,
                "bulk_used": bulk_used,
                "started_at": now,
                "published_at": None,
            }
        },
        upsert=True,
    )

    stats = {"delivered": 0, "failed": 0}

    def on_delivery(err, msg):
        stats["failed" if err is not None else "delivered"] += 1

    producer = Producer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 20,
        }
    )
    for _, symbol, message in items:
        while True:
            try:
                producer.produce(
                    TOPIC, key=symbol, value=json.dumps(message), on_delivery=on_delivery
                )
                break
            except BufferError:          # local queue full: let Kafka drain it
                producer.poll(0.5)
        producer.poll(0)
    producer.flush(120)

    log.info(
        "Published %d candles to topic '%s' (delivered=%d, failed=%d).",
        len(items), TOPIC, stats["delivered"], stats["failed"],
    )
    if stats["failed"] > 0 or stats["delivered"] < len(items):
        status.update_one(
            {"_id": "catch_up"},
            {"$set": {"state": "failed", "failed": stats["failed"]}},
        )
        raise RuntimeError(
            f"Kafka catch-up incomplete: delivered={stats['delivered']}/{len(items)}, failed={stats['failed']}"
        )
    status.update_one(
        {"_id": "catch_up"},
        {"$set": {"state": "published", "published_at": datetime.now(timezone.utc)}},
    )
    if args.wait:
        ok = wait_for_consumer_catchup(
            db,
            SYMBOLS,
            last_closed,
            gap_start=gap_start,
            gap_end=gap_end,
            expected_candles=existing + len(items),
            timeout_sec=args.wait_timeout,
        )
        if not ok:
            raise RuntimeError("Spark consumer-price did not catch up live_metrics before timeout.")
        status.update_one(
            {"_id": "catch_up"},
            {"$set": {"state": "up_to_date", "completed_at": datetime.now(timezone.utc)}},
        )
        log.info("Spark consumer finished catching up through %s UTC.", last_closed.strftime("%Y-%m-%d %H:%M"))
    else:
        log.info("The Spark consumer is now processing them: docker compose logs -f consumer-price")


if __name__ == "__main__":
    main()
