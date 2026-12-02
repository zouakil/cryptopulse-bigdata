"""Producer 2 - FRED + FOMC macro announcements -> Kafka topic `annonces` + MongoDB."""
from __future__ import annotations

import json
import logging
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from confluent_kafka import Producer
from dotenv import load_dotenv
from pymongo import MongoClient, UpdateOne

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.macro.fred_client import build_macro_events  # noqa: E402

load_dotenv()

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC_ANNONCES", "annonces")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "cryptopulse")
POLL_SECONDS = int(os.getenv("FRED_POLL_SECONDS", "3600"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("fred_producer")


def sync_once(producer: Producer, db) -> int:
    since = (datetime.now(timezone.utc).date() - timedelta(days=45)).isoformat()
    events, series_map = build_macro_events(start_date=since)

    now = datetime.now(timezone.utc)
    by_date: dict[str, dict] = {}
    for sid, rows in series_map.items():
        for d, val in rows:
            d_str = d.isoformat()
            if d_str >= since:
                by_date.setdefault(d_str, {"date": d_str, "updated_at": now})[sid] = val
    if by_date:
        daily_ops = [UpdateOne({"date": k}, {"$set": v}, upsert=True) for k, v in by_date.items()]
        db["macro_daily"].bulk_write(daily_ops, ordered=False)

    coll = db["macro_events"]
    existing = {
        (d["event_type"], d["event_date"])
        for d in coll.find({"event_date": {"$gte": since}}, {"_id": 0, "event_type": 1, "event_date": 1})
    }
    new_events = [e for e in events if (e["event_type"], e["event_date"]) not in existing]
    if not new_events:
        return 0
    ops = [
        UpdateOne(
            {"event_type": ev["event_type"], "event_date": ev["event_date"]},
            {"$set": ev},
            upsert=True,
        )
        for ev in new_events
    ]
    coll.bulk_write(ops, ordered=False)
    for ev in new_events:
        payload = {**ev, "t0_utc": ev["t0_utc"].isoformat(), "ingested_at": ev["ingested_at"].isoformat()}
        producer.produce(TOPIC, key=f"{ev['event_type']}:{ev['event_date']}", value=json.dumps(payload))
        producer.poll(0)
        log.info("Published new %s macro event (%s)", ev["event_type"], ev["event_date"])
    producer.flush(15)
    return len(new_events)


def main() -> None:
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "acks": "all"})
    db = MongoClient(MONGO_URI)[MONGO_DB]
    log.info("FRED producer running (topic=%s, interval=%ss)", TOPIC, POLL_SECONDS)
    while True:
        try:
            n = sync_once(producer, db)
            log.info("Sync complete (new_events=%d)", n)
        except Exception as exc:
            log.warning("FRED sync error: %s", exc)
        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log.info("Stopping FRED producer...")
