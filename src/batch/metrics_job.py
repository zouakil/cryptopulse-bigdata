"""Spark batch job - recompute live_metrics from the stored candles (catch-up and replay).

The live consumer only computes metrics for candles it receives while it runs.
This job does the same computation, with the same formulas, for ANY period already
stored in prix_crypto (backfilled history, nights when the pipeline was stopped...).

For every candle it builds the 30-minute window ending at that candle, compares it
with the baseline of the same crypto and the same hour of the day, and stores:
vol30, qvol30, z_vol, z_volume, level, is_alert, prev_level, alert_started.

Note: the baseline is computed on the last 30 days, so for those 30 days the scores
are "in-sample" (the baseline already contains those windows). Fine for a demo and
for choosing thresholds; mention it if you present the numbers as results.

Run (from the project root):
    docker compose run --rm batch-metrics               # last 30 days
    docker compose run --rm batch-metrics --days 7      # faster test
"""
import argparse
import os
from datetime import datetime, timedelta, timezone

from pymongo import ASCENDING, MongoClient, UpdateOne
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
MONGO_DB = os.getenv("MONGO_DB", "cryptopulse")
HDFS_URI = os.getenv("HDFS_URI", "hdfs://namenode:8020")
HISTORY_PATH = f"{HDFS_URI}/cryptopulse/silver/klines_1m"   # written by archive_job.py
WINDOW_MINUTES = 30
HIGH_Z = 2.0
EXTREME_Z = 3.0

parser = argparse.ArgumentParser()
parser.add_argument("--days", type=int, default=30, help="how many past days to (re)compute")
parser.add_argument(
    "--source",
    choices=["hdfs", "mongo"],
    default="hdfs",
    help="where the candle history is read from (hdfs = Parquet archive, run archive_job first)",
)
args = parser.parse_args()

spark = (
    SparkSession.builder.appName("metrics_job")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.mongodb.read.connection.uri", MONGO_URI)
    .config("spark.mongodb.read.database", MONGO_DB)
    .config("spark.mongodb.read.collection", "prix_crypto")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# make sure the unique index used by the consumer exists
MongoClient(MONGO_URI)[MONGO_DB]["live_metrics"].create_index(
    [("symbol", ASCENDING), ("window_end", ASCENDING)], unique=True, name="uniq_symbol_window_end"
)

# ---- 1. candles (30 extra minutes before the start, so the first windows are complete) --
candle_schema = T.StructType(
    [
        T.StructField("symbol", T.StringType()),
        T.StructField("open_time", T.TimestampType()),
        T.StructField("close", T.DoubleType()),
        T.StructField("ret_1m", T.DoubleType()),
        T.StructField("quote_volume", T.DoubleType()),
    ]
)
start = datetime.now(timezone.utc) - timedelta(days=args.days)
first_candle = start - timedelta(minutes=WINDOW_MINUTES)
if args.source == "hdfs":
    # Parquet history archived by archive_job.py (a snapshot: re-run the archive first
    # if you need the newest live candles). The "date" filter skips older folders.
    raw = (
        spark.read.parquet(HISTORY_PATH)
        .filter(F.col("date") >= F.lit(first_candle.date()))
        .select("symbol", "open_time", "close", "ret_1m", "quote_volume")
    )
else:
    raw = spark.read.format("mongodb").schema(candle_schema).load()

print(f"Reading the last {args.days} days of candles from {args.source}", flush=True)
candles = raw.filter(F.col("open_time") >= F.lit(first_candle)).filter(F.col("ret_1m").isNotNull())

# ---- 2. rolling 30-minute windows (same definition as the baseline job) ------------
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
    .filter(F.col("n") == WINDOW_MINUTES)
    .filter(F.col("open_time") >= F.lit(start))
    .withColumn("hour", F.hour("open_time"))
    .withColumn("vol30", F.sqrt("sum_r2"))
    .withColumn("qvol30", F.col("sum_qv"))
    .withColumn("log_vol30", F.log(F.col("vol30") + F.lit(1e-9)))
    .withColumn("log_qvol30", F.log(F.col("qvol30") + F.lit(1.0)))
)

# ---- 3. baseline of the same crypto and the same hour --------------------------------
baseline_schema = T.StructType(
    [
        T.StructField("symbol", T.StringType()),
        T.StructField("hour", T.IntegerType()),
        T.StructField("log_vol30_median", T.DoubleType()),
        T.StructField("log_vol30_mad", T.DoubleType()),
        T.StructField("log_qvol30_median", T.DoubleType()),
        T.StructField("log_qvol30_mad", T.DoubleType()),
    ]
)
baseline = (
    spark.read.format("mongodb")
    .option("collection", "baseline_zscore")
    .schema(baseline_schema)
    .load()
)


def robust_z(value, median, mad):
    """(x - median) / (1.4826 * MAD); null when the MAD is missing or zero."""
    return F.when(mad > 0, (value - median) / (F.lit(1.4826) * mad))


scored = (
    windows.join(F.broadcast(baseline), ["symbol", "hour"], "left")
    .withColumn("z_vol", robust_z(F.col("log_vol30"), F.col("log_vol30_median"), F.col("log_vol30_mad")))
    .withColumn("z_volume", robust_z(F.col("log_qvol30"), F.col("log_qvol30_median"), F.col("log_qvol30_mad")))
    .withColumn("zmax", F.greatest("z_vol", "z_volume"))
    .withColumn(
        "level",
        F.when(F.col("zmax").isNull(), "unknown")
        .when(F.col("zmax") >= EXTREME_Z, "extreme")
        .when(F.col("zmax") >= HIGH_Z, "high")
        .otherwise("normal"),
    )
    .withColumn("is_alert", F.col("level").isin("high", "extreme"))
)

# ---- 4. level of the previous minute -> report alert STARTS --------------------------
by_time = Window.partitionBy("symbol").orderBy("ts")
result = (
    scored.withColumn("prev_ts", F.lag("ts").over(by_time))
    .withColumn("prev_level_raw", F.lag("level").over(by_time))
    .withColumn(
        "prev_level",
        F.when(F.col("ts") - F.col("prev_ts") == 60, F.col("prev_level_raw")),
    )
    .withColumn(
        "alert_started",
        F.col("is_alert") & ~F.coalesce(F.col("prev_level").isin("high", "extreme"), F.lit(False)),
    )
    .select(
        "symbol",
        F.col("open_time").alias("window_end"),
        "hour",
        "close",
        "vol30",
        "qvol30",
        "log_vol30",
        "log_qvol30",
        "z_vol",
        "z_volume",
        "zmax",
        "level",
        "is_alert",
        "prev_level",
        "alert_started",
    )
)

result = result.cache()

# ---- 5. summary (distribution of levels and the strongest events) --------------------
counts = {row["level"]: row["count"] for row in result.groupBy("level").count().collect()}
total = sum(counts.values())
print(f"\nWindows scored: {total}", flush=True)
for level in ("normal", "high", "extreme", "unknown"):
    if level in counts:
        print(f"  {level:8s} {counts[level]:8d}  ({100 * counts[level] / total:.1f}%)", flush=True)

print("\nStrongest alert starts:", flush=True)
for row in result.filter("alert_started").orderBy(F.desc("zmax")).limit(10).collect():
    print(
        f"  {row['window_end']:%Y-%m-%d %H:%M}  {row['symbol']:9s} level={row['level']:8s} "
        f"z_vol={row['z_vol']} z_volume={row['z_volume']}",
        flush=True,
    )
print(f"Alert starts in total: {result.filter('alert_started').count()}", flush=True)


# ---- 6. write into MongoDB (upsert on symbol + window_end) ---------------------------
def write_partition(rows):
    client = MongoClient(MONGO_URI)
    collection = client[MONGO_DB]["live_metrics"]
    now = datetime.now(timezone.utc)
    operations = []
    for row in rows:
        doc = row.asDict()
        doc.pop("zmax", None)
        doc["processed_at"] = now
        doc["source"] = "batch"
        operations.append(
            UpdateOne(
                {"symbol": doc["symbol"], "window_end": doc["window_end"]},
                {"$set": doc},
                upsert=True,
            )
        )
        if len(operations) >= 2000:
            collection.bulk_write(operations, ordered=False)
            operations = []
    if operations:
        collection.bulk_write(operations, ordered=False)
    client.close()


print("\nWriting into live_metrics ...", flush=True)
result.foreachPartition(write_partition)
result.unpersist()
print("Done.", flush=True)
spark.stop()
