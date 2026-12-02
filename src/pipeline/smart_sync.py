"""Pre-flight freshness planner for CryptoPulse startup catch-up & automatic recalculations."""
from __future__ import annotations

import argparse
import json
import math
import os
from datetime import datetime, timedelta, timezone
from typing import Any

from dotenv import load_dotenv
from pymongo import MongoClient

load_dotenv()

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "cryptopulse")
SYMBOLS = [s.strip().upper() for s in os.getenv("SYMBOLS", "btcusdt,ethusdt,solusdt").split(",") if s.strip()]


def _as_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def snapshot_pre_state(db, now: datetime) -> dict[str, Any]:
    """Capture oldest candle & live_metrics gaps BEFORE catch_up fills MongoDB."""
    price_tips = []
    live_tips = []
    for sym in SYMBOLS:
        p = db["prix_crypto"].find_one({"symbol": sym}, {"_id": 0, "open_time": 1}, sort=[("open_time", -1)])
        m = db["live_metrics"].find_one({"symbol": sym}, {"_id": 0, "window_end": 1}, sort=[("window_end", -1)])
        price_tips.append(_as_utc(p["open_time"]) if p else datetime(2017, 8, 17, tzinfo=timezone.utc))
        live_tips.append(_as_utc(m["window_end"]) if m else datetime(2017, 8, 17, tzinfo=timezone.utc))

    oldest_price = min(price_tips)
    oldest_live = min(live_tips)
    price_gap_hrs = max(0.0, (now - oldest_price).total_seconds() / 3600.0)
    live_gap_hrs = max(0.0, (now - oldest_live).total_seconds() / 3600.0)
    today_date = now.date()
    gap_days = max(0, (today_date - min(oldest_price, oldest_live).date()).days)

    payload = {
        "_id": "smart_sync_pre",
        "captured_at": now,
        "oldest_price": oldest_price,
        "oldest_live": oldest_live,
        "price_gap_hours": round(price_gap_hrs, 2),
        "live_gap_hours": round(live_gap_hrs, 2),
        "gap_days": gap_days,
    }
    db["pipeline_status"].update_one({"_id": "smart_sync_pre"}, {"$set": payload}, upsert=True)
    return payload


def build_plan(db, now: datetime, force_full: bool = False, force_analytics: bool = False) -> dict[str, Any]:
    """Compute exactly which catch-up & Spark/ML calculations are required before launching UI."""
    pre = db["pipeline_status"].find_one({"_id": "smart_sync_pre"}) or {}
    cu = db["pipeline_status"].find_one({"_id": "catch_up"}) or {}
    sync_doc = db["pipeline_status"].find_one({"_id": "smart_sync"}) or {}

    # Also measure live vs stored directly in case of manual runs
    min_live_end = None
    min_price_end = None
    for sym in SYMBOLS:
        p = db["prix_crypto"].find_one({"symbol": sym}, {"_id": 0, "open_time": 1}, sort=[("open_time", -1)])
        m = db["live_metrics"].find_one({"symbol": sym}, {"_id": 0, "window_end": 1}, sort=[("window_end", -1)])
        pts = _as_utc(p["open_time"]) if p else None
        mts = _as_utc(m["window_end"]) if m else None
        if pts and (min_price_end is None or pts < min_price_end):
            min_price_end = pts
        if mts and (min_live_end is None or mts < min_live_end):
            min_live_end = mts

    pre_gap_days = int(pre.get("gap_days", 0))
    pre_live_hrs = float(pre.get("live_gap_hours", 0.0))
    pre_price_hrs = float(pre.get("price_gap_hours", 0.0))
    bulk_used = bool(cu.get("bulk_used", False))
    replayed_candles = int(cu.get("target", 0))

    live_behind_price_min = 0.0
    if min_price_end and min_live_end:
        live_behind_price_min = max(0.0, (min_price_end - min_live_end).total_seconds() / 60.0)
    elif min_price_end and not min_live_end:
        live_behind_price_min = 99999.0

    # Check timestamps of Silver/Gold/News/Macro artifacts
    d1_doc = db["prix_crypto_1d"].find_one({}, {"_id": 0, "updated_at": 1}, sort=[("updated_at", -1)])
    reg_doc = db["market_regimes"].find_one({}, {"_id": 0, "date": 1, "updated_at": 1}, sort=[("date", -1)])
    fc_doc = db["forecasts"].find_one({"model": "chronos2", "horizon": "14d"}, {"_id": 0, "latest_date": 1, "updated_at": 1}, sort=[("updated_at", -1)])
    es_doc = db["event_studies"].find_one({}, {"_id": 0, "updated_at": 1}, sort=[("updated_at", -1)])
    q1_1s_cnt = db["event_studies_1s"].count_documents({})
    unscored_news = db["news_articles"].count_documents({"finbert_score": {"$exists": False}})
    news_doc = db["news_timeline"].find_one({}, {"_id": 0, "timestamp": 1}, sort=[("timestamp", -1)])
    macro_d_doc = db["macro_daily"].find_one({}, {"_id": 0, "updated_at": 1}, sort=[("updated_at", -1)])
    last_macro_ev = db["macro_events"].find_one({"t0_utc": {"$lte": now}}, {"_id": 0, "t0_utc": 1}, sort=[("t0_utc", -1)])

    today_str = now.date().isoformat()
    reg_date = reg_doc.get("date") if reg_doc else None
    reg_updated = _as_utc(reg_doc.get("updated_at")) if reg_doc else None
    fc_updated = _as_utc(fc_doc.get("updated_at")) if fc_doc else None
    es_updated = _as_utc(es_doc.get("updated_at")) if es_doc else None
    d1_updated = _as_utc(d1_doc.get("updated_at")) if d1_doc else None
    news_ts = _as_utc(news_doc.get("timestamp")) if news_doc else None
    macro_updated = _as_utc(macro_d_doc.get("updated_at")) if macro_d_doc else None
    last_ev_t0 = _as_utc(last_macro_ev.get("t0_utc")) if last_macro_ev else None

    last_arch_at = _as_utc(sync_doc.get("last_archive_at")) or d1_updated

    # Freshness rules ("as if it was never down")
    macro_age_hrs = (now - macro_updated).total_seconds() / 3600.0 if macro_updated else 999.0
    news_age_min = (now - news_ts).total_seconds() / 60.0 if news_ts else 9999.0
    arch_age_hrs = (now - last_arch_at).total_seconds() / 3600.0 if last_arch_at else 999.0
    reg_age_hrs = (now - reg_updated).total_seconds() / 3600.0 if reg_updated else 999.0
    fc_age_hrs = (now - fc_updated).total_seconds() / 3600.0 if fc_updated else 999.0

    need_macro = force_analytics or (macro_age_hrs >= 4.0) or (pre_gap_days >= 1)
    need_news = force_analytics or (news_age_min >= 20.0) or (pre_gap_days >= 1)
    need_finbert = bool(force_analytics or need_news or unscored_news > 0)
    need_q1_1s = bool(force_analytics or q1_1s_cnt == 0 or (last_ev_t0 is not None and es_updated is not None and last_ev_t0 > es_updated))

    gap_days = max(pre_gap_days, int(math.ceil(live_behind_price_min / 1440.0)))
    was_offline_notably = (pre_price_hrs >= 1.0) or (pre_live_hrs >= 1.0) or bulk_used or (replayed_candles >= 180)
    new_utc_day = (reg_date is None) or (reg_date < today_str)

    need_archive_days = 0
    if force_full or force_analytics or bulk_used or gap_days >= 1 or (was_offline_notably and arch_age_hrs >= 2.0):
        need_archive_days = min(max(gap_days + 2, 3), 3650)

    need_metrics_days = 0
    if force_full or bulk_used or (live_behind_price_min > 5.0):
        need_metrics_days = min(max(gap_days + 2, 7), 90)

    need_baseline = bool(force_full or (need_metrics_days > 0) or (db["baseline_zscore"].count_documents({}) < len(SYMBOLS) * 24))
    need_resample = bool(force_analytics or need_archive_days > 0 or d1_updated is None or (now - d1_updated).total_seconds() / 3600.0 >= 6.0)
    need_regime = bool(force_analytics or need_resample or new_utc_day or reg_age_hrs >= 6.0)
    need_event_study = bool(
        force_analytics
        or es_updated is None
        or (last_ev_t0 is not None and last_ev_t0 > es_updated)
    )
    need_forecasts = bool(
        force_analytics
        or fc_doc is None
        or need_regime
        or fc_age_hrs >= 6.0
        or (reg_date is not None and fc_doc.get("latest_date", "") < reg_date)
    )

    return {
        "gap_days": gap_days,
        "pre_price_gap_hours": pre_price_hrs,
        "pre_live_gap_hours": pre_live_hrs,
        "live_behind_price_min": round(live_behind_price_min, 1),
        "replayed_candles": replayed_candles,
        "bulk_used": bulk_used,
        "need_macro": need_macro,
        "need_news": need_news,
        "need_finbert": need_finbert,
        "need_q1_1s": need_q1_1s,
        "need_archive_days": need_archive_days,
        "need_baseline": need_baseline,
        "need_metrics_days": need_metrics_days,
        "need_resample": need_resample,
        "need_regime": need_regime,
        "need_event_study": need_event_study,
        "need_forecasts": need_forecasts,
        "need_hdfs": any(
            [
                need_archive_days > 0,
                need_baseline,
                need_metrics_days > 0,
                need_resample,
                need_regime,
                need_event_study,
            ]
        ),
    }


def mark_synced(db, now: datetime) -> None:
    db["pipeline_status"].update_one(
        {"_id": "smart_sync"},
        {
            "$set": {
                "last_sync_at": now,
                "last_archive_at": now,
                "last_resample_at": now,
                "last_regime_at": now,
                "last_forecast_at": now,
            }
        },
        upsert=True,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Pre-flight downtime & freshness planner")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--pre", action="store_true", help="Snapshot pre-catchup candle/metrics timestamps")
    group.add_argument("--plan", action="store_true", help="Print JSON sync plan to stdout")
    group.add_argument("--mark-synced", action="store_true", help="Record successful full sync timestamp")
    parser.add_argument("--full", action="store_true")
    parser.add_argument("--analytics", action="store_true")
    args = parser.parse_args()

    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]
    now = datetime.now(timezone.utc)

    if args.pre:
        snap = snapshot_pre_state(db, now)
        print(
            f"Pre-catchup gap check: price_gap={snap['price_gap_hours']}h, "
            f"live_metrics_gap={snap['live_gap_hours']}h, gap_days={snap['gap_days']}d"
        )
    elif args.plan:
        plan = build_plan(db, now, force_full=args.full, force_analytics=args.analytics)
        print(json.dumps(plan))
    elif args.mark_synced:
        mark_synced(db, now)
        print("Sync state recorded cleanly.")
    client.close()


if __name__ == "__main__":
    main()
