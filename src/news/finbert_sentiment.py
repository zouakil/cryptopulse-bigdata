"""Financial sentiment ML scoring (ProsusAI/finbert on GPU) over GDELT headlines."""
from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from typing import Any

import torch
from dotenv import load_dotenv
from pymongo import ASCENDING, MongoClient, UpdateOne
from transformers import AutoModelForSequenceClassification, AutoTokenizer

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.common.hdfs_bronze import save_gold_json  # noqa: E402

load_dotenv()

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "cryptopulse")
FINBERT_MODEL = os.getenv("FINBERT_MODEL", "ProsusAI/finbert")
BATCH_SIZE = 256

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("finbert_sentiment")


@lru_cache(maxsize=1)
def _load_finbert():
    device = "cuda" if torch.cuda.is_available() else "cpu"
    dtype = torch.float16 if device == "cuda" else torch.float32
    log.info("Loading %s on device=%s (%s)", FINBERT_MODEL, device, dtype)
    tokenizer = AutoTokenizer.from_pretrained(FINBERT_MODEL)
    model = AutoModelForSequenceClassification.from_pretrained(FINBERT_MODEL, torch_dtype=dtype).to(device)
    model.eval()
    id2label = {int(k): str(v).lower() for k, v in model.config.id2label.items()}
    return tokenizer, model, device, id2label


def score_titles(titles: list[str], batch_size: int = BATCH_SIZE) -> list[dict[str, Any]]:
    """Run ProsusAI/finbert inference on headline strings; returns pos/neg/neu/score/label per title."""
    if not titles:
        return []
    tokenizer, model, device, id2label = _load_finbert()
    pos_idx = next((k for k, v in id2label.items() if "pos" in v), 0)
    neg_idx = next((k for k, v in id2label.items() if "neg" in v), 1)
    neu_idx = next((k for k, v in id2label.items() if "neu" in v), 2)

    results: list[dict[str, Any]] = []
    with torch.inference_mode():
        for start in range(0, len(titles), batch_size):
            chunk = [t[:240] if t else "" for t in titles[start : start + batch_size]]
            enc = tokenizer(
                chunk,
                padding=True,
                truncation=True,
                max_length=72,
                return_tensors="pt",
            ).to(device)
            logits = model(**enc).logits.float()
            probs = torch.softmax(logits, dim=-1).cpu().numpy()
            for row in probs:
                p_pos = float(row[pos_idx])
                p_neg = float(row[neg_idx])
                p_neu = float(row[neu_idx])
                best_idx = int(row.argmax())
                lbl = id2label.get(best_idx, "neutral")
                results.append(
                    {
                        "finbert_pos": round(p_pos, 4),
                        "finbert_neg": round(p_neg, 4),
                        "finbert_neu": round(p_neu, 4),
                        "finbert_score": round(p_pos - p_neg, 4),
                        "finbert_label": lbl,
                    }
                )
    return results


def annotate_article_dicts(articles: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Attach FinBERT scores in-place to newly fetched headline dicts (used by live producer)."""
    if not articles:
        return articles
    scores = score_titles([a.get("title", "") for a in articles])
    for art, sc in zip(articles, scores):
        art.update(sc)
    return articles


def rebuild_daily_sentiment_summary(db) -> int:
    """Aggregate daily FinBERT + GDELT tone per coin (BTC/ETH/SOL) and MACRO into news_sentiment_daily."""
    pipeline = [
        {"$match": {"finbert_score": {"$exists": True}, "published_at": {"$ne": None}}},
        {
            "$project": {
                "date": {"$dateToString": {"format": "%Y-%m-%d", "date": "$published_at"}},
                "coins": {"$ifNull": ["$coins", ["CRYPTO"]]},
                "finbert_score": 1,
                "finbert_label": 1,
                "tone": 1,
            }
        },
        {"$unwind": "$coins"},
        {
            "$group": {
                "_id": {"date": "$date", "scope": "$coins"},
                "n_articles": {"$sum": 1},
                "finbert_mean": {"$avg": "$finbert_score"},
                "pos_count": {"$sum": {"$cond": [{"$eq": ["$finbert_label", "positive"]}, 1, 0]}},
                "neg_count": {"$sum": {"$cond": [{"$eq": ["$finbert_label", "negative"]}, 1, 0]}},
                "gdelt_tone_mean": {"$avg": "$tone"},
            }
        },
    ]
    rows = list(db["news_articles"].aggregate(pipeline, allowDiskUse=True))
    coll = db["news_sentiment_daily"]
    coll.create_index([("date", ASCENDING), ("scope", ASCENDING)], unique=True, name="uniq_sent_date_scope")

    now = datetime.now(timezone.utc)
    ops = []
    snap = []
    for r in rows:
        n = max(1, int(r["n_articles"]))
        doc = {
            "date": r["_id"]["date"],
            "scope": r["_id"]["scope"],
            "n_articles": int(r["n_articles"]),
            "finbert_mean": round(float(r["finbert_mean"]), 4),
            "finbert_pos_share": round(float(r["pos_count"]) / n, 4),
            "finbert_neg_share": round(float(r["neg_count"]) / n, 4),
            "gdelt_tone_mean": round(float(r["gdelt_tone_mean"]), 4) if r.get("gdelt_tone_mean") is not None else None,
            "updated_at": now,
        }
        ops.append(UpdateOne({"date": doc["date"], "scope": doc["scope"]}, {"$set": doc}, upsert=True))
        snap.append({k: v for k, v in doc.items() if k != "updated_at"})

    for i in range(0, len(ops), 5000):
        coll.bulk_write(ops[i : i + 5000], ordered=False)
    save_gold_json("news_sentiment_daily.json", snap)
    log.info("Upserted %d daily coin/macro FinBERT sentiment records in news_sentiment_daily", len(ops))
    return len(ops)


def main() -> None:
    parser = argparse.ArgumentParser(description="Score news_articles headlines with ProsusAI/finbert on GPU")
    parser.add_argument("--recompute", action="store_true", help="Re-score even articles that already have finbert_score")
    args = parser.parse_args()

    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]
    coll = db["news_articles"]

    query = {} if args.recompute else {"finbert_score": {"$exists": False}}
    total_todo = coll.count_documents(query)
    log.info("FinBERT backlog: %d articles to score", total_todo)

    if total_todo > 0:
        cursor = coll.find(query, {"_id": 1, "title": 1}).batch_size(4096)
        chunk_ids, chunk_titles = [], []
        processed = 0
        for doc in cursor:
            chunk_ids.append(doc["_id"])
            chunk_titles.append(doc.get("title", ""))
            if len(chunk_ids) >= 4096:
                scores = score_titles(chunk_titles)
                ops = [UpdateOne({"_id": oid}, {"$set": sc}) for oid, sc in zip(chunk_ids, scores)]
                coll.bulk_write(ops, ordered=False)
                processed += len(ops)
                log.info("Scored %d / %d articles (%.1f%%)", processed, total_todo, processed / total_todo * 100.0)
                chunk_ids, chunk_titles = [], []

        if chunk_ids:
            scores = score_titles(chunk_titles)
            ops = [UpdateOne({"_id": oid}, {"$set": sc}) for oid, sc in zip(chunk_ids, scores)]
            coll.bulk_write(ops, ordered=False)
            processed += len(ops)
            log.info("Scored %d / %d articles (100.0%%)", processed, total_todo)

    rebuild_daily_sentiment_summary(db)
    client.close()


if __name__ == "__main__":
    main()
