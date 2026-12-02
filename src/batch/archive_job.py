"""Spark batch job - archive the candle history from MongoDB to HDFS (Parquet).

    MongoDB cryptopulse.prix_crypto
        -> hdfs://namenode:8020/cryptopulse/silver/klines_1m/date=YYYY-MM-DD/part-*.parquet

"silver" = cleaned, typed and deduplicated data (the raw Binance files would be "bronze").
One folder per day, rows sorted by (symbol, open_time) inside the file.

The job is idempotent: dynamic partition overwrite replaces only the days it writes,
so it can be re-run (for example every night for the day that just ended).

At the end it reads the Parquet files back and checks the row count and duplicates.

Run (from the project root):
    docker compose run --rm batch-archive                # last 365 days (everything we have)
    docker compose run --rm batch-archive --days 3       # only the last 3 days
"""
import argparse
import os
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
MONGO_DB = os.getenv("MONGO_DB", "cryptopulse")
HDFS_URI = os.getenv("HDFS_URI", "hdfs://namenode:8020")
OUTPUT = f"{HDFS_URI}/cryptopulse/silver/klines_1m"

parser = argparse.ArgumentParser()
parser.add_argument("--days", type=int, default=None, help="only archive the last N days")
args = parser.parse_args()

spark = (
    SparkSession.builder.appName("archive_job")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    .config("spark.hadoop.dfs.replication", "1")   # one datanode: a replication of 3 can never be met
    .config("spark.mongodb.read.connection.uri", MONGO_URI)
    .config("spark.mongodb.read.database", MONGO_DB)
    .config("spark.mongodb.read.collection", "prix_crypto")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

schema = T.StructType(
    [
        T.StructField("symbol", T.StringType()),
        T.StructField("interval", T.StringType()),
        T.StructField("open_time", T.TimestampType()),
        T.StructField("close_time", T.TimestampType()),
        T.StructField("open", T.DoubleType()),
        T.StructField("high", T.DoubleType()),
        T.StructField("low", T.DoubleType()),
        T.StructField("close", T.DoubleType()),
        T.StructField("volume", T.DoubleType()),
        T.StructField("quote_volume", T.DoubleType()),
        T.StructField("trades", T.LongType()),
        T.StructField("taker_buy_volume", T.DoubleType()),
        T.StructField("ret_1m", T.DoubleType()),
        T.StructField("range_pct", T.DoubleType()),
        T.StructField("source", T.StringType()),   # "archive" for backfilled candles, null for live ones
    ]
)

start = None
df = spark.read.format("mongodb").schema(schema).load()
if args.days is not None:
    # Snap to 00:00 UTC so dynamic partition overwrite replaces only complete days
    # and never truncates the earliest archived day mid-day.
    start = (datetime.now(timezone.utc) - timedelta(days=args.days)).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    df = df.filter(F.col("open_time") >= F.lit(start))

df = df.withColumn("date", F.to_date("open_time"))
n_mongo = df.count()
print(f"\nRows read from MongoDB: {n_mongo}", flush=True)

# ---- write: one folder per day, one file per day ---------------------------------------
print(f"Writing Parquet to {OUTPUT} ...", flush=True)
(
    df.repartition("date")
    .sortWithinPartitions("symbol", "open_time")
    .write.mode("overwrite")
    .partitionBy("date")
    .parquet(OUTPUT)
)

# ---- verify: read back from HDFS ---------------------------------------------------------
back = spark.read.parquet(OUTPUT)
if start is not None:
    back = back.filter(F.col("open_time") >= F.lit(start))

n_back = back.count()
n_distinct = back.select("symbol", "open_time").distinct().count()
days = back.select("date").distinct().count()
first_day, last_day = back.agg(F.min("date"), F.max("date")).first()

print("\n--- Verification ---", flush=True)
print(f"Rows read back from HDFS : {n_back}", flush=True)
print(f"Rows match MongoDB       : {n_back == n_mongo}", flush=True)
print(f"Duplicate (symbol, time) : {n_back - n_distinct}", flush=True)
print(f"Days archived            : {days} ({first_day} -> {last_day})", flush=True)
print("\nRows per crypto:", flush=True)
for row in back.groupBy("symbol").count().orderBy("symbol").collect():
    print(f"  {row['symbol']:9s} {row['count']}", flush=True)

spark.stop()
