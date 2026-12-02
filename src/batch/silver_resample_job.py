"""Spark Silver job: resample Silver 1m klines into 1h & 1d, plus mirror macro/news to HDFS."""
import os
from datetime import datetime, timezone

from pymongo import ASCENDING, MongoClient, UpdateOne
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
MONGO_DB = os.getenv("MONGO_DB", "cryptopulse")
HDFS_URI = os.getenv("HDFS_URI", "hdfs://namenode:8020")

IN_1M = f"{HDFS_URI}/cryptopulse/silver/klines_1m"
OUT_1H = f"{HDFS_URI}/cryptopulse/silver/klines_1h"
OUT_1D = f"{HDFS_URI}/cryptopulse/silver/klines_1d"
OUT_MACRO = f"{HDFS_URI}/cryptopulse/silver/macro_events"
OUT_NEWS = f"{HDFS_URI}/cryptopulse/silver/news_15m"
OUT_ARTICLES = f"{HDFS_URI}/cryptopulse/silver/news_articles"


def aggregate_ohlcv(df, bucket_col, interval_label):
    """Aggregate 1m candles into higher-timeframe OHLCV + realized volatility."""
    agg = (
        df.withColumn("bucket", bucket_col)
        .withColumn("r2", F.coalesce(F.col("ret_1m") * F.col("ret_1m"), F.lit(0.0)))
        .groupBy("symbol", "bucket")
        .agg(
            F.min_by("open", "open_time").alias("open"),
            F.max("high").alias("high"),
            F.min("low").alias("low"),
            F.max_by("close", "open_time").alias("close"),
            F.sum("volume").alias("volume"),
            F.sum("quote_volume").alias("quote_volume"),
            F.sum("trades").alias("trades"),
            F.sum("taker_buy_volume").alias("taker_buy_volume"),
            F.sqrt(F.sum("r2")).alias("realized_vol"),
            F.count("*").alias("n_candles"),
        )
        .withColumnRenamed("bucket", "open_time")
        .withColumn("interval", F.lit(interval_label))
        .withColumn(
            "ret",
            F.when((F.col("open") > 0) & (F.col("close") > 0), F.log(F.col("close") / F.col("open"))),
        )
        .withColumn(
            "range_pct",
            F.when(F.col("open") > 0, (F.col("high") - F.col("low")) / F.col("open")),
        )
    )
    return agg


def write_mongo_collection(df, coll_name, index_name):
    rows = df.collect()
    client = MongoClient(MONGO_URI)
    coll = client[MONGO_DB][coll_name]
    coll.create_index([("symbol", ASCENDING), ("open_time", ASCENDING)], unique=True, name=index_name)
    now = datetime.now(timezone.utc)
    ops = []
    for row in rows:
        doc = row.asDict()
        doc["updated_at"] = now
        ops.append(
            UpdateOne(
                {"symbol": doc["symbol"], "open_time": doc["open_time"]},
                {"$set": doc},
                upsert=True,
            )
        )
        if len(ops) >= 5000:
            coll.bulk_write(ops, ordered=False)
            ops = []
    if ops:
        coll.bulk_write(ops, ordered=False)
    client.close()
    print(f"Upserted {len(rows)} docs into {MONGO_DB}.{coll_name}", flush=True)


def main():
    spark = (
        SparkSession.builder.appName("silver_resample_job")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "12")
        .config("spark.hadoop.dfs.replication", "1")
        .config("spark.mongodb.read.connection.uri", MONGO_URI)
        .config("spark.mongodb.read.database", MONGO_DB)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    df_1m = spark.read.parquet(IN_1M)

    df_1h = aggregate_ohlcv(df_1m, F.date_trunc("hour", "open_time"), "1h")
    df_1h.coalesce(6).write.mode("overwrite").parquet(OUT_1H)
    write_mongo_collection(df_1h, "prix_crypto_1h", "uniq_symbol_open_time_1h")

    df_1d = aggregate_ohlcv(df_1m, F.date_trunc("day", "open_time"), "1d")
    df_1d.coalesce(1).write.mode("overwrite").parquet(OUT_1D)
    write_mongo_collection(df_1d, "prix_crypto_1d", "uniq_symbol_open_time_1d")

    # Mirror macro_events and news_timeline from MongoDB to HDFS Silver Parquet
    macro_schema = T.StructType(
        [
            T.StructField("event_type", T.StringType()),
            T.StructField("event_date", T.StringType()),
            T.StructField("t0_utc", T.TimestampType()),
            T.StructField("ny_time", T.StringType()),
            T.StructField("value", T.DoubleType()),
            T.StructField("delta", T.DoubleType()),
            T.StructField("direction", T.StringType()),
            T.StructField("is_unscheduled", T.BooleanType()),
            T.StructField("source", T.StringType()),
        ]
    )
    macro_df = spark.read.format("mongodb").option("collection", "macro_events").schema(macro_schema).load()
    if macro_df.count() > 0:
        macro_df.coalesce(1).write.mode("overwrite").parquet(OUT_MACRO)
        print(f"Mirrored {macro_df.count()} macro_events to {OUT_MACRO}", flush=True)

    news_schema = T.StructType(
        [
            T.StructField("query_group", T.StringType()),
            T.StructField("timestamp", T.TimestampType()),
            T.StructField("article_count", T.LongType()),
            T.StructField("norm_total", T.LongType()),
            T.StructField("share_pct", T.DoubleType()),
            T.StructField("avg_tone", T.DoubleType()),
        ]
    )
    news_df = spark.read.format("mongodb").option("collection", "news_timeline").schema(news_schema).load()
    if news_df.count() > 0:
        news_df.coalesce(2).write.mode("overwrite").parquet(OUT_NEWS)
        print(f"Mirrored {news_df.count()} news_timeline rows to {OUT_NEWS}", flush=True)

    articles_schema = T.StructType(
        [
            T.StructField("url", T.StringType()),
            T.StructField("title", T.StringType()),
            T.StructField("domain", T.StringType()),
            T.StructField("tone", T.DoubleType()),
            T.StructField("category", T.StringType()),
            T.StructField("coins", T.ArrayType(T.StringType())),
            T.StructField("published_at", T.TimestampType()),
        ]
    )
    art_df = spark.read.format("mongodb").option("collection", "news_articles").schema(articles_schema).load()
    if art_df.count() > 0:
        art_df.coalesce(1).write.mode("overwrite").parquet(OUT_ARTICLES)
        print(f"Mirrored {art_df.count()} news_articles to {OUT_ARTICLES}", flush=True)

    spark.stop()


if __name__ == "__main__":
    main()
