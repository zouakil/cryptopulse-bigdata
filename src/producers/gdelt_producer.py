"""Producer 3 - Live GDELT 15-minute GKG news feed & headlines -> Kafka topic `news` + MongoDB."""
from __future__ import annotations

import json
import logging
import os
import sys
import time
from pathlib import Path

from confluent_kafka import Producer
from dotenv import load_dotenv
from pymongo import MongoClient, UpdateOne

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.news.finbert_sentiment import annotate_article_dicts  # noqa: E402
from src.news.gdelt_client import fetch_latest_live_gkg  # noqa: E402

load_dotenv()

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC_NEWS", "news")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "cryptopulse")
POLL_SECONDS = int(os.getenv("GDELT_POLL_SECONDS", "900"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("gdelt_producer")


def poll_once(producer: Producer, db) -> tuple[int, int]:
    tl_rows, art_rows = fetch_latest_live_gkg()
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
        for r in tl_rows:
            payload = {**r, "timestamp": r["timestamp"].isoformat(), "ingested_at": r["ingested_at"].isoformat()}
            producer.produce(TOPIC, key=r["query_group"], value=json.dumps(payload))
            producer.poll(0)
        producer.flush(15)

    if art_rows:
        try:
            annotate_article_dicts(art_rows)
        except Exception as exc:
            log.warning("FinBERT annotation skipped cleanly: %s", exc)
        art_ops = [UpdateOne({"url": a["url"]}, {"$set": a}, upsert=True) for a in art_rows]
        db["news_articles"].bulk_write(art_ops, ordered=False)

    return len(tl_rows), len(art_rows)


def main() -> None:
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "acks": "all"})
    db = MongoClient(MONGO_URI)[MONGO_DB]
    log.info("GDELT GKG producer running (topic=%s, interval=%ss)", TOPIC, POLL_SECONDS)
    while True:
        try:
            n_tl, n_art = poll_once(producer, db)
            log.info("GDELT poll complete (buckets=%d, articles=%d)", n_tl, n_art)
        except Exception as exc:
            log.warning("GDELT poll error: %s", exc)
        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log.info("Stopping GDELT producer...")
