"""Backfill FRED macro releases (CPI, NFP) & Fed FOMC decisions into MongoDB + HDFS + Kafka."""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer
from dotenv import load_dotenv
from pymongo import ASCENDING, MongoClient, UpdateOne

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.common.hdfs_bronze import save_bronze_json  # noqa: E402
from src.macro.fred_client import build_macro_events  # noqa: E402

load_dotenv()

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "cryptopulse")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_ANNONCES = os.getenv("KAFKA_TOPIC_ANNONCES", "annonces")


def publish_to_kafka(events: list[dict]) -> int:
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "acks": "all"})
    for ev in events:
        payload = {**ev, "t0_utc": ev["t0_utc"].isoformat(), "ingested_at": ev["ingested_at"].isoformat()}
        key = f"{ev['event_type']}:{ev['event_date']}"
        producer.produce(TOPIC_ANNONCES, key=key, value=json.dumps(payload))
        producer.poll(0)
    producer.flush(30)
    return len(events)


def main() -> None:
    parser = argparse.ArgumentParser(description="Backfill FRED & FOMC macro announcements")
    parser.add_argument("--start-date", default="2017-08-01")
    parser.add_argument("--publish-kafka", action="store_true", help="also publish events to Kafka annonces")
    args = parser.parse_args()

    events, series_map = build_macro_events(start_date=args.start_date)

    db = MongoClient(MONGO_URI)[MONGO_DB]
    coll = db["macro_events"]
    coll.create_index([("event_type", ASCENDING), ("event_date", ASCENDING)], unique=True, name="uniq_macro_event")

    ops = [
        UpdateOne(
            {"event_type": ev["event_type"], "event_date": ev["event_date"]},
            {"$set": ev},
            upsert=True,
        )
        for ev in events
    ]
    if ops:
        coll.bulk_write(ops, ordered=False)

    # Also store daily macro reference indicators (DFF, DFEDTARU, T10Y2Y, CPIAUCSL, UNRATE) for regime/ML joins
    macro_daily = db["macro_daily"]
    macro_daily.create_index([("date", ASCENDING)], unique=True, name="uniq_macro_date")
    by_date: dict[str, dict] = {}
    for sid, rows in series_map.items():
        for d, val in rows:
            d_str = d.isoformat()
            by_date.setdefault(d_str, {"date": d_str, "updated_at": datetime.now(timezone.utc)})[sid] = val
    if by_date:
        daily_ops = [UpdateOne({"date": k}, {"$set": v}, upsert=True) for k, v in by_date.items()]
        macro_daily.bulk_write(daily_ops, ordered=False)

    save_bronze_json("fred/macro_events_normalized.json", events)
    counts = {}
    for ev in events:
        counts[ev["event_type"]] = counts.get(ev["event_type"], 0) + 1
    print(f"Stored {len(events)} macro events in {MONGO_DB}.macro_events: {counts}")
    print(f"Stored {len(by_date)} macro series dates in {MONGO_DB}.macro_daily")

    if args.publish_kafka and events:
        n_pub = publish_to_kafka(events)
        print(f"Published {n_pub} events to Kafka topic '{TOPIC_ANNONCES}'")


if __name__ == "__main__":
    main()
