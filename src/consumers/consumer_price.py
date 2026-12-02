"""Spark consumer 1 - Kafka topic `price` -> MongoDB collection `prix_crypto`.

Steps (Structured Streaming):
  1. read the Kafka topic
  2. parse the JSON into typed columns
  3. add per-candle features: ret_1m (log return) and range_pct (high-low amplitude)
  4. deduplicate within each micro-batch and write every micro-batch into MongoDB
     with an UPSERT (unique index on symbol + open_time -> replays never create duplicates)
  5. for every new candle, compute the 30-minute volatility and volume, compare them
     with the nightly baseline (robust z-score) and upsert the result in `live_metrics`

Spark remembers its position in Kafka thanks to the checkpoint folder:
after a stop or a crash it resumes where it left off.
"""
from bisect import bisect_right
import math
import os
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from pymongo import ASCENDING, MongoClient, UpdateOne
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")   # container address
TOPIC = os.getenv("KAFKA_TOPIC_PRICE", "price")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
MONGO_DB = os.getenv("MONGO_DB", "cryptopulse")
CHECKPOINT = os.getenv("CHECKPOINT_DIR", "/checkpoints/price")
MAX_OFFSETS_PER_TRIGGER = int(os.getenv("MAX_OFFSETS_PER_TRIGGER", "2000"))

spark = (
    SparkSession.builder.appName("consumer_price")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")   # default 200 is far too many here
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# Shape of the JSON sent by the Binance producer
schema = T.StructType(
    [
        T.StructField("symbol", T.StringType()),
        T.StructField("interval", T.StringType()),
        T.StructField("open_time", T.LongType()),
        T.StructField("close_time", T.LongType()),
        T.StructField("open", T.DoubleType()),
        T.StructField("high", T.DoubleType()),
        T.StructField("low", T.DoubleType()),
        T.StructField("close", T.DoubleType()),
        T.StructField("volume", T.DoubleType()),
        T.StructField("quote_volume", T.DoubleType()),
        T.StructField("trades", T.LongType()),
        T.StructField("taker_buy_volume", T.DoubleType()),
        T.StructField("event_time", T.LongType()),
        T.StructField("ingested_at", T.StringType()),
    ]
)

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")   # only used on the very first run
    .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
    .option("failOnDataLoss", "false")
    .load()
)

parsed = (
    raw.select(F.from_json(F.col("value").cast("string"), schema).alias("m"))
    .select("m.*")
    .filter(F.col("symbol").isNotNull() & F.col("open_time").isNotNull())
    .filter(F.col("open") > 0)
    .withColumn("ret_1m", F.log(F.col("close") / F.col("open")))
    .withColumn("range_pct", (F.col("high") - F.col("low")) / F.col("open"))
)

mongo_client = MongoClient(MONGO_URI)
collection = mongo_client[MONGO_DB]["prix_crypto"]
collection.create_index(
    [("symbol", ASCENDING), ("open_time", ASCENDING)],
    unique=True,
    name="uniq_symbol_open_time",
)
collection.create_index(
    [("open_time", ASCENDING), ("symbol", ASCENDING)],
    name="idx_open_time_symbol",
)

# ---- live metrics: 30-minute window compared with the nightly baseline ------------
live_collection = mongo_client[MONGO_DB]["live_metrics"]
live_collection.create_index(
    [("symbol", 1), ("window_end", 1)], unique=True, name="uniq_symbol_window_end"
)
baseline_collection = mongo_client[MONGO_DB]["baseline_zscore"]

WINDOW_MINUTES = 30
HIGH_Z = 2.0               # "high"    : clearly above what is normal for this hour
EXTREME_Z = 3.0            # "extreme" : far above what is normal for this hour
BASELINE_REFRESH_SECONDS = 600
_baseline_cache = {"loaded_at": 0.0, "data": {}}


def get_baseline(symbol, hour):
    """Baseline row for (symbol, hour of day UTC). Reloaded every 10 minutes,
    so the values recomputed by the nightly batch job are picked up automatically."""
    if time.time() - _baseline_cache["loaded_at"] > BASELINE_REFRESH_SECONDS:
        data = {(d["symbol"], d["hour"]): d for d in baseline_collection.find({})}
        _baseline_cache.update(loaded_at=time.time(), data=data)
        print(f"[baseline] loaded {len(data)} rows", flush=True)
    return _baseline_cache["data"].get((symbol, hour))


def robust_z(value, median, mad):
    """Robust z-score: (x - median) / (1.4826 * MAD). Same formula as in the notes."""
    if median is None or mad is None or mad <= 0:
        return None
    return (value - median) / (1.4826 * mad)


def level_from_z(z):
    if z is None:
        return "unknown"
    if z >= EXTREME_Z:
        return "extreme"
    if z >= HIGH_Z:
        return "high"
    return "normal"


def load_symbol_candles(symbol, min_open_time, max_open_time):
    """Fetch candles needed for all 30-minute windows between min_open_time and max_open_time."""
    start = min_open_time - timedelta(minutes=WINDOW_MINUTES)
    cursor = collection.find(
        {"symbol": symbol, "open_time": {"$gt": start, "$lte": max_open_time}},
        {"_id": 0, "open_time": 1, "ret_1m": 1, "quote_volume": 1},
    ).sort("open_time", ASCENDING)
    times = []
    entries = []
    for doc in cursor:
        t = doc["open_time"]
        if t.tzinfo is None:
            t = t.replace(tzinfo=timezone.utc)
        times.append(t)
        entries.append((doc.get("ret_1m"), doc.get("quote_volume")))
    return times, entries


def compute_live_metrics(symbol, last_open_time, close_price, symbol_cache=None):
    """Metrics for the 30 candles ending at `last_open_time`.

    Same definition as the batch job:
      log_vol30  = log(sqrt(sum of ret_1m^2) + 1e-9)
      log_qvol30 = log(sum of quote_volume + 1)
    Returns None if the window is incomplete (missing candles)."""
    start = last_open_time - timedelta(minutes=WINDOW_MINUTES)
    if symbol_cache is not None:
        times, entries = symbol_cache
        lo = bisect_right(times, start)
        hi = bisect_right(times, last_open_time)
        window = entries[lo:hi]
    else:
        cursor = collection.find(
            {"symbol": symbol, "open_time": {"$gt": start, "$lte": last_open_time}},
            {"_id": 0, "ret_1m": 1, "quote_volume": 1},
        )
        window = [(c.get("ret_1m"), c.get("quote_volume")) for c in cursor]

    if len(window) < WINDOW_MINUTES:
        return None
    returns = [r for r, _ in window]
    if any(r is None for r in returns):
        return None

    vol30 = math.sqrt(sum(r * r for r in returns))
    qvol30 = sum((qv or 0.0) for _, qv in window)
    log_vol = math.log(vol30 + 1e-9)
    log_qvol = math.log(qvol30 + 1.0)

    base = get_baseline(symbol, last_open_time.hour)
    z_vol = z_volume = None
    if base:
        z_vol = robust_z(log_vol, base.get("log_vol30_median"), base.get("log_vol30_mad"))
        z_volume = robust_z(log_qvol, base.get("log_qvol30_median"), base.get("log_qvol30_mad"))

    known = [z for z in (z_vol, z_volume) if z is not None]
    level = level_from_z(max(known)) if known else "unknown"

    return {
        "symbol": symbol,
        "window_end": last_open_time,
        "hour": last_open_time.hour,
        "close": close_price,
        "vol30": vol30,
        "qvol30": qvol30,
        "log_vol30": log_vol,
        "log_qvol30": log_qvol,
        "z_vol": z_vol,
        "z_volume": z_volume,
        "level": level,
        "is_alert": level in ("high", "extreme"),
        "baseline_computed_at": base.get("computed_at") if base else None,
    }


def ms_to_dt(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc) if ms is not None else None


def parse_iso(value):
    try:
        if not value:
            return None
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def write_batch(batch_df, batch_id):
    """Called by Spark for every micro-batch."""
    rows = batch_df.collect()
    if not rows:
        return

    now = datetime.now(timezone.utc)
    unique_docs = {}
    for row in rows:
        d = row.asDict()
        open_time = ms_to_dt(d["open_time"])
        doc = {
            "symbol": d["symbol"],
            "interval": d["interval"],
            "open_time": open_time,
            "close_time": ms_to_dt(d["close_time"]),
            "open": d["open"],
            "high": d["high"],
            "low": d["low"],
            "close": d["close"],
            "volume": d["volume"],
            "quote_volume": d["quote_volume"],
            "trades": d["trades"],
            "taker_buy_volume": d["taker_buy_volume"],
            "ret_1m": d["ret_1m"],
            "range_pct": d["range_pct"],
            "event_time": ms_to_dt(d["event_time"]),
            "ingested_at": parse_iso(d["ingested_at"]),
            "processed_at": now,
        }
        unique_docs[(doc["symbol"], open_time)] = doc

    operations = [
        UpdateOne(
            {"symbol": doc["symbol"], "open_time": doc["open_time"]},
            {"$set": doc},
            upsert=True,
        )
        for doc in unique_docs.values()
    ]
    new_candles = sorted(
        (doc["symbol"], doc["open_time"], doc["close"]) for doc in unique_docs.values()
    )

    result = collection.bulk_write(operations, ordered=False)

    # Pre-load each symbol's candle window once per micro-batch (candles are already in MongoDB).
    by_symbol_times = defaultdict(list)
    for symbol, open_time, _ in new_candles:
        by_symbol_times[symbol].append(open_time)
    candle_cache = {
        symbol: load_symbol_candles(symbol, ts_list[0], ts_list[-1])
        for symbol, ts_list in by_symbol_times.items()
    }

    def fmt(z):
        return "n/a" if z is None else f"{z:.2f}"

    live_operations = []
    alert_windows = 0     # windows currently in "high" or "extreme"
    new_alerts = 0        # alert EVENTS: start or escalation
    last_levels = {}      # latest level seen per symbol inside this batch
    last_times = {}       # latest window_end seen per symbol inside this batch
    for symbol, open_time, close_price in new_candles:
        metrics = compute_live_metrics(
            symbol, open_time, close_price, symbol_cache=candle_cache[symbol]
        )
        if metrics is None:
            continue

        # Level of the previous minute (only reuse in-batch state when consecutive).
        prev_minute = open_time - timedelta(minutes=1)
        if last_times.get(symbol) == prev_minute:
            prev_level = last_levels.get(symbol)
        else:
            previous = live_collection.find_one(
                {"symbol": symbol, "window_end": prev_minute},
                {"_id": 0, "level": 1},
            )
            prev_level = previous["level"] if previous else None
        last_levels[symbol] = metrics["level"]
        last_times[symbol] = open_time

        was_alert = prev_level in ("high", "extreme")
        metrics["prev_level"] = prev_level
        metrics["alert_started"] = metrics["is_alert"] and not was_alert

        live_operations.append(
            UpdateOne(
                {"symbol": symbol, "window_end": open_time},
                {"$set": {**metrics, "processed_at": now}},
                upsert=True,
            )
        )
        if metrics["is_alert"]:
            alert_windows += 1

        label = None
        if metrics["alert_started"]:
            label = "ALERT START"
        elif metrics["level"] == "extreme" and prev_level == "high":
            label = "ESCALATED"
        elif not metrics["is_alert"] and was_alert:
            label = "BACK TO NORMAL"
        if label:
            if label != "BACK TO NORMAL":
                new_alerts += 1
            if now - open_time > timedelta(minutes=15):
                continue            # replayed (old) candle: counted, but not printed
            print(
                f"  {label} {symbol} {open_time:%Y-%m-%d %H:%M} level={metrics['level']} "
                f"z_vol={fmt(metrics['z_vol'])} z_volume={fmt(metrics['z_volume'])}",
                flush=True,
            )
    if live_operations:
        live_collection.bulk_write(live_operations, ordered=False)

    print(
        f"[batch {batch_id}] rows={len(rows)} deduped={len(operations)} "
        f"inserted={result.upserted_count} updated={result.modified_count} "
        f"live_metrics={len(live_operations)} in_alert={alert_windows} new_alerts={new_alerts}",
        flush=True,
    )


query = (
    parsed.writeStream.foreachBatch(write_batch)
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT)
    .trigger(processingTime="10 seconds")
    .start()
)
query.awaitTermination()
