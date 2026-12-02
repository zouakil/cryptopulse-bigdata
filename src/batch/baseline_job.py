"""Spark batch job - baseline ("what is normal?") for the z-score.

For each crypto and each hour of the day (UTC) it computes, over the last N days,
the typical value and the spread of two metrics measured on 30-minute windows:

  log_vol30  = log( sqrt( sum of ret_1m^2 over 30 candles ) + 1e-9 )   -> realized volatility
  log_qvol30 = log( sum of quote_volume over 30 candles + 1 )           -> traded volume (USDT)

Statistics stored per (symbol, hour): median, MAD, mean, std for both metrics.
The live consumer will later compare each new 30-minute window with these values:

    robust z = (x - median) / (1.4826 * MAD)

Run (from the project root):
    docker compose run --rm batch-baseline
"""
import argparse
import os
from datetime import datetime, timedelta, timezone

from pymongo import ASCENDING, MongoClient
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
MONGO_DB = os.getenv("MONGO_DB", "cryptopulse")
HDFS_URI = os.getenv("HDFS_URI", "hdfs://namenode:8020")
HISTORY_PATH = f"{HDFS_URI}/cryptopulse/silver/klines_1m"   # written by archive_job.py
WINDOW_MINUTES = 30
METRICS = ["log_vol30", "log_qvol30"]

parser = argparse.ArgumentParser()
parser.add_argument("--days", type=int, default=30, help="history used for the baseline")
parser.add_argument(
    "--source",
    choices=["hdfs", "mongo"],
    default="hdfs",
    help="where the candle history is read from (hdfs = Parquet archive)",
)
args = parser.parse_args()

spark = (
    SparkSession.builder.appName("baseline_job")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.mongodb.read.connection.uri", MONGO_URI)
    .config("spark.mongodb.read.database", MONGO_DB)
    .config("spark.mongodb.read.collection", "prix_crypto")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# Explicit schema: no inference, and only the columns we need are read.
schema = T.StructType(
    [
        T.StructField("symbol", T.StringType()),
        T.StructField("open_time", T.TimestampType()),
        T.StructField("ret_1m", T.DoubleType()),
        T.StructField("quote_volume", T.DoubleType()),
    ]
)

start = datetime.now(timezone.utc) - timedelta(days=args.days)
if args.source == "hdfs":
    # Parquet history archived by archive_job.py. Filtering on the partition column
    # "date" lets Spark skip the folders of older days entirely.
    raw = (
        spark.read.parquet(HISTORY_PATH)
        .filter(F.col("date") >= F.lit(start.date()))
        .select("symbol", "open_time", "ret_1m", "quote_volume")
    )
else:
    raw = spark.read.format("mongodb").schema(schema).load()

print(f"Reading the last {args.days} days of candles from {args.source}", flush=True)
candles = raw.filter(F.col("open_time") >= F.lit(start)).filter(F.col("ret_1m").isNotNull())

# ---- 1. rolling 30-minute windows (one window ending at every candle) ----------
# rangeBetween works on time (seconds), so missing candles do not shift the window.
rolling = (
    Window.partitionBy("symbol")
    .orderBy("ts")
    .rangeBetween(-(WINDOW_MINUTES - 1) * 60, 0)
)

windows = (
    candles.withColumn("ts", F.col("open_time").cast("long"))
    .withColumn("r2", F.col("ret_1m") * F.col("ret_1m"))
    .withColumn("n", F.count("ret_1m").over(rolling))
    .withColumn("sum_r2", F.sum("r2").over(rolling))
    .withColumn("sum_qv", F.sum("quote_volume").over(rolling))
    .filter(F.col("n") == WINDOW_MINUTES)          # keep complete windows only
    .withColumn("hour", F.hour("open_time"))       # hour (UTC) at the end of the window
    .withColumn("log_vol30", F.log(F.sqrt("sum_r2") + F.lit(1e-9)))
    .withColumn("log_qvol30", F.log(F.col("sum_qv") + F.lit(1.0)))
    .select("symbol", "hour", *METRICS)
)

# ---- 2. median, mean, std per (symbol, hour) ------------------------------------
keys = ["symbol", "hour"]
stats = windows.groupBy(*keys).agg(
    F.count("*").alias("n_windows"),
    *[F.percentile_approx(m, 0.5, 10000).alias(f"{m}_median") for m in METRICS],
    *[F.mean(m).alias(f"{m}_mean") for m in METRICS],
    *[F.stddev(m).alias(f"{m}_std") for m in METRICS],
)

# ---- 3. MAD = median of |x - median| (second pass) ------------------------------
deviations = windows.join(
    stats.select(*keys, *[f"{m}_median" for m in METRICS]), keys
)
for m in METRICS:
    deviations = deviations.withColumn(
        f"{m}_absdev", F.abs(F.col(m) - F.col(f"{m}_median"))
    )

mads = deviations.groupBy(*keys).agg(
    *[F.percentile_approx(f"{m}_absdev", 0.5, 10000).alias(f"{m}_mad") for m in METRICS]
)

baseline = stats.join(mads, keys).orderBy(*keys)
rows = baseline.collect()          # at most 10 cryptos x 24 hours = 240 rows
print(f"Baseline rows computed: {len(rows)}", flush=True)

# ---- 4. store in MongoDB (upsert on symbol + hour) ------------------------------
collection = MongoClient(MONGO_URI)[MONGO_DB]["baseline_zscore"]
collection.create_index(
    [("symbol", ASCENDING), ("hour", ASCENDING)], unique=True, name="uniq_symbol_hour"
)

now = datetime.now(timezone.utc)
for row in rows:
    doc = row.asDict()
    doc["window_days"] = args.days
    doc["window_minutes"] = WINDOW_MINUTES
    doc["computed_at"] = now
    collection.update_one(
        {"symbol": doc["symbol"], "hour": doc["hour"]}, {"$set": doc}, upsert=True
    )

sample = next((r for r in rows if r["symbol"] == "BTCUSDT" and r["hour"] == 14), None)
if sample is not None:
    print("Sample BTCUSDT hour 14:", {k: round(v, 3) if isinstance(v, float) else v
                                       for k, v in sample.asDict().items()}, flush=True)
print(f"Stored in {MONGO_DB}.baseline_zscore", flush=True)
spark.stop()
