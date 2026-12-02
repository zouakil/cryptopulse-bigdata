"""Create the project database objects and indexes in MongoDB (idempotent)."""
import os

from dotenv import load_dotenv
from pymongo import ASCENDING, MongoClient

load_dotenv()

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "cryptopulse")

INDEX_SPECS = {
    "prix_crypto": [
        ([("symbol", ASCENDING), ("open_time", ASCENDING)], True, "uniq_symbol_open_time"),
        ([("open_time", ASCENDING), ("symbol", ASCENDING)], False, "idx_open_time_symbol"),
    ],
    "prix_crypto_1h": [
        ([("symbol", ASCENDING), ("open_time", ASCENDING)], True, "uniq_symbol_open_time_1h"),
    ],
    "prix_crypto_1d": [
        ([("symbol", ASCENDING), ("open_time", ASCENDING)], True, "uniq_symbol_open_time_1d"),
    ],
    "macro_events": [
        ([("event_type", ASCENDING), ("event_date", ASCENDING)], True, "uniq_macro_event"),
        ([("t0_utc", ASCENDING)], False, "idx_macro_t0"),
    ],
    "macro_daily": [
        ([("date", ASCENDING)], True, "uniq_macro_date"),
    ],
    "news_timeline": [
        ([("query_group", ASCENDING), ("timestamp", ASCENDING)], True, "uniq_news_bucket"),
        ([("timestamp", ASCENDING)], False, "idx_news_ts"),
    ],
    "news_articles": [
        ([("url", ASCENDING)], True, "uniq_article_url"),
        ([("published_at", ASCENDING)], False, "idx_article_pub"),
        ([("coins", ASCENDING), ("published_at", ASCENDING)], False, "idx_article_coins"),
    ],
    "baseline_zscore": [
        ([("symbol", ASCENDING), ("hour", ASCENDING)], True, "uniq_symbol_hour"),
    ],
    "live_metrics": [
        ([("symbol", ASCENDING), ("window_end", ASCENDING)], True, "uniq_symbol_window_end"),
    ],
    "market_regimes": [
        ([("symbol", ASCENDING), ("date", ASCENDING)], True, "uniq_regime_symbol_date"),
    ],
    "valuation_odds": [
        (
            [("symbol", ASCENDING), ("market_health", ASCENDING), ("valuation_label", ASCENDING)],
            True,
            "uniq_val_bucket",
        ),
    ],
    "event_studies": [
        ([("study_type", ASCENDING), ("key", ASCENDING)], True, "uniq_event_study"),
    ],
    "forecasts": [
        ([("symbol", ASCENDING), ("model", ASCENDING), ("horizon", ASCENDING)], True, "uniq_forecast_key"),
    ],
}


def ensure_indexes(db) -> None:
    """Create collections and indexes if missing."""
    existing = set(db.list_collection_names())
    for coll_name, indexes in INDEX_SPECS.items():
        if coll_name not in existing:
            db.create_collection(coll_name)
        coll = db[coll_name]
        for keys, unique, name in indexes:
            coll.create_index(keys, unique=unique, name=name)


def main() -> None:
    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]
    ensure_indexes(db)
    print(f"Database '{MONGO_DB}' ready. Collections: {sorted(db.list_collection_names())}")
    print("Indexes on prix_crypto:", list(db.prix_crypto.index_information().keys()))


if __name__ == "__main__":
    main()
