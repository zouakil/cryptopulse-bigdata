"""Resumable GDELT 15-minute GKG v2 backfill across macro event windows + recent continuous news."""
from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from dotenv import load_dotenv
from pymongo import ASCENDING, MongoClient, UpdateOne

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.news.gdelt_client import fetch_buckets_parallel  # noqa: E402

load_dotenv()

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "cryptopulse")

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("gdelt_backfill")


def align_15m(ts: datetime) -> datetime:
    t = ts.astimezone(timezone.utc) if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
    return t.replace(minute=(t.minute // 15) * 15, second=0, microsecond=0)


def collect_target_buckets(
    events: list[dict],
    window_hours: int,
    recent_days: int,
    now_utc: datetime,
) -> list[datetime]:
    """Build a sorted deduplicated list of UTC 15m timestamps across macro windows + recent continuous days."""
    buckets: set[datetime] = set()

    # 1. Macro announcement event windows [T0 - window_hours, T0 + window_hours] @ 15m
    step_15m = timedelta(minutes=15)
    for ev in events:
        t0 = align_15m(ev["t0_utc"])
        cur = t0 - timedelta(hours=window_hours)
        end = t0 + timedelta(hours=window_hours)
        while cur <= end:
            if cur <= now_utc:
                buckets.add(cur)
            cur += step_15m

    # 2. Continuous recent coverage: last 3d @ 15m, days 4..recent_days @ 1h
    anchor = align_15m(now_utc) - timedelta(minutes=15)
    if recent_days > 0:
        hi_res_days = min(3, recent_days)
        cur = align_15m(now_utc - timedelta(days=hi_res_days))
        while cur <= anchor:
            buckets.add(cur)
            cur += step_15m

        if recent_days > hi_res_days:
            cur_hr = (now_utc - timedelta(days=recent_days)).replace(minute=0, second=0, microsecond=0)
            stop_hi = align_15m(now_utc - timedelta(days=hi_res_days))
            while cur_hr < stop_hi:
                buckets.add(cur_hr)
                cur_hr += timedelta(hours=1)

    return sorted(buckets, reverse=True)


def flush_mongo(db, tl_rows: list[dict], art_rows: list[dict]) -> tuple[int, int]:
    n_tl = 0
    if tl_rows:
        ops = [
            UpdateOne(
                {"query_group": r["query_group"], "timestamp": r["timestamp"]},
                {"$set": r},
                upsert=True,
            )
            for r in tl_rows
        ]
        db["news_timeline"].bulk_write(ops, ordered=False)
        n_tl = len(ops)

    n_art = 0
    if art_rows:
        art_ops = [
            UpdateOne(
                {"url": a["url"]},
                {"$set": a},
                upsert=True,
            )
            for a in art_rows
        ]
        db["news_articles"].bulk_write(art_ops, ordered=False)
        n_art = len(art_ops)

    return n_tl, n_art


def collect_catchup_buckets(
    db,
    etypes: list[str],
    window_hours: int,
    now_utc: datetime,
) -> tuple[list[datetime], datetime | None]:
    """Collect only missed 15m/1h GKG timestamps since the latest stored news_timeline row."""
    last_doc = db["news_timeline"].find_one({}, {"_id": 0, "timestamp": 1}, sort=[("timestamp", -1)])
    last_ts = align_15m(last_doc["timestamp"]) if last_doc else align_15m(now_utc - timedelta(days=14))
    anchor = align_15m(now_utc) - timedelta(minutes=15)
    if (now_utc - last_ts) < timedelta(minutes=20):
        return [], last_ts

    # Cap initial backfill gap at 30 days if timeline was completely empty
    floor_ts = max(last_ts + timedelta(minutes=15), align_15m(now_utc - timedelta(days=30)))
    hi_res_floor = max(floor_ts, align_15m(now_utc - timedelta(days=3)))
    buckets: set[datetime] = set()

    # 1. Recent 3d (or since last_ts) at 15m resolution
    cur = hi_res_floor
    while cur <= anchor:
        buckets.add(cur)
        cur += timedelta(minutes=15)

    # 2. Any older offline gap beyond 3d at 1h resolution
    cur_hr = floor_ts.replace(minute=0, second=0, microsecond=0)
    while cur_hr < hi_res_floor:
        buckets.add(cur_hr)
        cur_hr += timedelta(hours=1)

    # 3. Full 15m resolution around any macro announcements that occurred while offline
    events = list(
        db["macro_events"].find(
            {"t0_utc": {"$gte": last_ts - timedelta(hours=window_hours)}, "event_type": {"$in": etypes}},
            {"_id": 0, "t0_utc": 1},
        )
    )
    for ev in events:
        t0 = align_15m(ev["t0_utc"])
        cur_m = t0 - timedelta(hours=window_hours)
        end_m = min(t0 + timedelta(hours=window_hours), anchor)
        while cur_m <= end_m:
            buckets.add(cur_m)
            cur_m += timedelta(minutes=15)

    return sorted(buckets, reverse=True), last_ts


def main() -> None:
    parser = argparse.ArgumentParser(description="Backfill GDELT v2 GKG timelines & clickable headlines")
    parser.add_argument("--since", default="2017-08-01", help="earliest macro event_date YYYY-MM-DD")
    parser.add_argument("--event-types", default="CPI,FOMC,NFP,PCE,PPI", help="comma-separated macro types")
    parser.add_argument("--window-hours", type=int, default=2, help="half-window in hours around each T0")
    parser.add_argument("--recent-days", type=int, default=14, help="continuous recent news days (3d @15m + older @1h)")
    parser.add_argument("--max-windows", type=int, default=0, help="cap recent macro events (0=all)")
    parser.add_argument("--workers", type=int, default=20)
    parser.add_argument("--auto-catchup", action="store_true", help="only fetch missed news buckets since latest stored timestamp")
    args = parser.parse_args()

    etypes = [t.strip().upper() for t in args.event_types.split(",") if t.strip()]
    db = MongoClient(MONGO_URI)[MONGO_DB]

    db["news_timeline"].create_index([("query_group", ASCENDING), ("timestamp", ASCENDING)], unique=True, name="uniq_news_bucket")
    db["news_articles"].create_index([("url", ASCENDING)], unique=True, name="uniq_article_url")
    db["news_articles"].create_index([("published_at", ASCENDING)], name="idx_article_pub")

    now_utc = datetime.now(timezone.utc)
    if args.auto_catchup:
        all_buckets, last_ts = collect_catchup_buckets(db, etypes, args.window_hours, now_utc)
        if not all_buckets:
            log.info("GDELT auto-catchup: already fresh (latest=%s), skipping.", last_ts.strftime("%Y-%m-%d %H:%M") if last_ts else "none")
            return
        log.info(
            "GDELT auto-catchup: catching up %d missed GKG zips since %s UTC (%d workers)",
            len(all_buckets), last_ts.strftime("%Y-%m-%d %H:%M") if last_ts else "start", args.workers,
        )
    else:
        events = list(
            db["macro_events"].find(
                {"event_date": {"$gte": args.since}, "event_type": {"$in": etypes}},
                {"_id": 0, "event_type": 1, "event_date": 1, "t0_utc": 1},
            ).sort("t0_utc", 1)
        )
        if args.max_windows > 0:
            events = events[-args.max_windows :]

        all_buckets = collect_target_buckets(events, args.window_hours, args.recent_days, now_utc)
        log.info(
            "GDELT v2 backfill: %d macro events (%s) + %dd continuous -> %d unique GKG zips (%d workers)",
            len(events), ",".join(etypes), args.recent_days, len(all_buckets), args.workers,
        )

    chunk_size = 200
    total_tl, total_art = 0, 0
    for start in range(0, len(all_buckets), chunk_size):
        batch = all_buckets[start : start + chunk_size]
        tl_rows, art_rows = fetch_buckets_parallel(batch, max_workers=args.workers, upload_hdfs=False)
        n_tl, n_art = flush_mongo(db, tl_rows, art_rows)
        total_tl += n_tl
        total_art += n_art
        done = min(start + chunk_size, len(all_buckets))
        log.info(
            "[%d/%d buckets] batch_tl=%d batch_art=%d (cum_tl=%d cum_art=%d)",
            done, len(all_buckets), n_tl, n_art, total_tl, total_art,
        )


if __name__ == "__main__":
    main()
