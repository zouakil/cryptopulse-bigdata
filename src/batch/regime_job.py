"""Spark Gold job: daily Bull/Bear regimes, Market Health Status, Valuation & Empirical Odds."""
import math
import os
from collections import defaultdict
from datetime import datetime, timezone

from pymongo import ASCENDING, MongoClient, UpdateOne
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
MONGO_DB = os.getenv("MONGO_DB", "cryptopulse")
HDFS_URI = os.getenv("HDFS_URI", "hdfs://namenode:8020")

IN_1D = f"{HDFS_URI}/cryptopulse/silver/klines_1d"
OUT_REGIMES = f"{HDFS_URI}/cryptopulse/gold/market_regimes"
OUT_ODDS = f"{HDFS_URI}/cryptopulse/gold/valuation_odds"


def main():
    spark = (
        SparkSession.builder.appName("regime_job")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.hadoop.dfs.replication", "1")
        .config("spark.mongodb.read.connection.uri", MONGO_URI)
        .config("spark.mongodb.read.database", MONGO_DB)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    daily = spark.read.parquet(IN_1D).withColumn("date", F.date_format("open_time", "yyyy-MM-dd"))

    # Rolling windows ordered by epoch day index
    daily = daily.withColumn("day_idx", F.datediff(F.to_date("date"), F.lit("1970-01-01")))
    by_sym = Window.partitionBy("symbol").orderBy("day_idx")
    w30 = by_sym.rowsBetween(-29, 0)
    w50 = by_sym.rowsBetween(-49, 0)
    w200 = by_sym.rowsBetween(-199, 0)
    w365 = by_sym.rowsBetween(-364, 0)
    w_all = by_sym.rowsBetween(Window.unboundedPreceding, 0)

    df = (
        daily.withColumn("sma_50", F.when(F.count("close").over(w50) >= 30, F.avg("close").over(w50)))
        .withColumn("sma_200", F.when(F.count("close").over(w200) >= 120, F.avg("close").over(w200)))
        .withColumn("mayer_multiple", F.when(F.col("sma_200") > 0, F.col("close") / F.col("sma_200")))
        .withColumn("close_7d_ago", F.lag("close", 7).over(by_sym))
        .withColumn("close_30d_ago", F.lag("close", 30).over(by_sym))
        .withColumn("ret_7d", F.when(F.col("close_7d_ago") > 0, (F.col("close") - F.col("close_7d_ago")) / F.col("close_7d_ago")))
        .withColumn("ret_30d", F.when(F.col("close_30d_ago") > 0, (F.col("close") - F.col("close_30d_ago")) / F.col("close_30d_ago")))
        .withColumn("min_365d", F.min("low").over(w365))
        .withColumn("max_365d", F.max("high").over(w365))
        .withColumn("mean_365d", F.avg("close").over(w365))
        .withColumn("std_365d", F.stddev("close").over(w365))
        .withColumn("ath_to_date", F.max("high").over(w_all))
        .withColumn("min_all", F.min("low").over(w_all))
        .withColumn(
            "price_pct_365d",
            F.when(F.col("max_365d") > F.col("min_365d"), 100.0 * (F.col("close") - F.col("min_365d")) / (F.col("max_365d") - F.col("min_365d"))).otherwise(50.0),
        )
        .withColumn(
            "price_pct_all",
            F.when(F.col("ath_to_date") > F.col("min_all"), 100.0 * (F.col("close") - F.col("min_all")) / (F.col("ath_to_date") - F.col("min_all"))).otherwise(50.0),
        )
        .withColumn(
            "price_z_365d",
            F.when(F.col("std_365d") > 0, (F.col("close") - F.col("mean_365d")) / F.col("std_365d")),
        )
        .withColumn("drawdown_ath_pct", F.when(F.col("ath_to_date") > 0, 100.0 * (F.col("close") - F.col("ath_to_date")) / F.col("ath_to_date")))
        .withColumn("vol_mean_30d", F.avg("realized_vol").over(w30))
        .withColumn("vol_std_30d", F.stddev("realized_vol").over(w30))
        .withColumn("vol_z_30d", F.when(F.col("vol_std_30d") > 0, (F.col("realized_vol") - F.col("vol_mean_30d")) / F.col("vol_std_30d")).otherwise(0.0))
        .withColumn("qv_mean_30d", F.avg("quote_volume").over(w30))
        .withColumn("qv_std_30d", F.stddev("quote_volume").over(w30))
        .withColumn("volume_z_30d", F.when(F.col("qv_std_30d") > 0, (F.col("quote_volume") - F.col("qv_mean_30d")) / F.col("qv_std_30d")).otherwise(0.0))
        # Forward returns (only non-null when future date exists)
        .withColumn("fwd_close_7d", F.lead("close", 7).over(by_sym))
        .withColumn("fwd_close_30d", F.lead("close", 30).over(by_sym))
        .withColumn("fwd_close_90d", F.lead("close", 90).over(by_sym))
        .withColumn("fwd_ret_7d", F.when(F.col("fwd_close_7d").isNotNull(), (F.col("fwd_close_7d") - F.col("close")) / F.col("close")))
        .withColumn("fwd_ret_30d", F.when(F.col("fwd_close_30d").isNotNull(), (F.col("fwd_close_30d") - F.col("close")) / F.col("close")))
        .withColumn("fwd_ret_90d", F.when(F.col("fwd_close_90d").isNotNull(), (F.col("fwd_close_90d") - F.col("close")) / F.col("close")))
    )

    # Regime, Market Health & Valuation classifications
    df = (
        df.withColumn(
            "regime",
            F.when((F.col("close") > F.coalesce(F.col("sma_200"), F.col("sma_50"))) & (F.col("ret_30d") >= 0), "Bull")
            .when((F.col("close") < F.coalesce(F.col("sma_200"), F.col("sma_50"))) & (F.col("ret_30d") <= 0), "Bear")
            .otherwise("Sideways"),
        )
        .withColumn(
            "market_health",
            F.when((F.col("vol_z_30d") >= 2.8) & ((F.col("ret_30d") < -0.10) | (F.col("price_pct_365d") <= 25)), "Panic / Capitulation")
            .when((F.col("vol_z_30d") >= 1.8) | (F.col("volume_z_30d") >= 2.5), "High Stress")
            .when((F.col("ret_30d") >= 0.25) & ((F.col("price_pct_365d") >= 85) | (F.col("mayer_multiple") >= 1.7)), "Euphoria / Overheated")
            .when(F.col("regime") == "Bull", "Calm / Bull")
            .when(F.col("regime") == "Bear", "Bear / Downtrend")
            .otherwise("Neutral / Sideways"),
        )
        .withColumn(
            "valuation_label",
            F.when((F.col("price_pct_365d") <= 20) | (F.col("mayer_multiple") < 0.85), "Deep Discount")
            .when(F.col("price_pct_365d") <= 40, "Cheap")
            .when(F.col("price_pct_365d") < 70, "Fair Value")
            .when((F.col("price_pct_365d") < 88) & (F.coalesce(F.col("mayer_multiple"), F.lit(1.0)) < 1.7), "Extended")
            .otherwise("Overheated"),
        )
    )

    # Join macro_events flags and macro_daily if available
    macro_ev_schema = T.StructType([T.StructField("event_date", T.StringType()), T.StructField("event_type", T.StringType())])
    macro_ev = spark.read.format("mongodb").option("collection", "macro_events").schema(macro_ev_schema).load()
    macro_days = macro_ev.groupBy("event_date").agg(F.collect_set("event_type").alias("macro_events_today"))

    macro_daily_cols = (
        "DFF", "DFEDTARU", "T10Y2Y", "CPIAUCSL", "PCEPI", "PPIACO",
        "DGS10", "DGS2", "VIXCLS", "DTWEXBGS", "BAMLH0A0HYM2", "WALCL", "M2SL",
    )
    # Conservative point-in-time publication lags (in days from observation/period-start date)
    # so zero future-published FRED data leaks into earlier trading days.
    pub_lag_groups = (
        (1, ("DFF", "DFEDTARU", "T10Y2Y", "DGS10", "DGS2", "VIXCLS", "DTWEXBGS", "BAMLH0A0HYM2")),
        (2, ("WALCL",)),
        (45, ("CPIAUCSL", "PPIACO")),
        (60, ("PCEPI", "M2SL")),
    )
    macro_daily_schema = T.StructType(
        [T.StructField("date", T.StringType())]
        + [T.StructField(c, T.DoubleType()) for c in macro_daily_cols]
    )
    macro_daily = spark.read.format("mongodb").option("collection", "macro_daily").schema(macro_daily_schema).load().cache()

    df = (
        df.join(macro_days, df["date"] == macro_days["event_date"], "left")
        .drop("event_date")
    )
    for lag_days, cols_tuple in pub_lag_groups:
        shifted = (
            macro_daily.select("date", *cols_tuple)
            .withColumn("avail_date", F.date_format(F.date_add(F.to_date("date"), lag_days), "yyyy-MM-dd"))
            .groupBy("avail_date")
            .agg(*[F.max(c).alias(c) for c in cols_tuple])
            .withColumnRenamed("avail_date", "date")
        )
        df = df.join(shifted, "date", "left")
    macro_daily.unpersist()

    ff_win = Window.partitionBy("symbol").orderBy("day_idx").rowsBetween(Window.unboundedPreceding, 0)
    for col_name in macro_daily_cols:
        df = df.withColumn(col_name, F.last(col_name, ignorenulls=True).over(ff_win))

    df = df.withColumn("is_macro_day", F.size(F.coalesce(F.col("macro_events_today"), F.array())) > 0)

    out_cols = [
        "symbol", "date", "open_time", "open", "high", "low", "close",
        "volume", "quote_volume", "realized_vol", "ret", "ret_7d", "ret_30d",
        "sma_50", "sma_200", "mayer_multiple", "price_pct_365d", "price_pct_all",
        "price_z_365d", "drawdown_ath_pct", "vol_z_30d", "volume_z_30d",
        "regime", "market_health", "valuation_label",
        "is_macro_day", "macro_events_today",
        *macro_daily_cols,
        "fwd_ret_7d", "fwd_ret_30d", "fwd_ret_90d",
    ]
    df_out = df.select(*out_cols).cache()
    df_out.coalesce(1).write.mode("overwrite").parquet(OUT_REGIMES)

    # Empirical conditional forward-return odds per (symbol, market_health, valuation_label)
    odds_df = (
        df_out.filter(F.col("fwd_ret_30d").isNotNull())
        .groupBy("symbol", "market_health", "valuation_label")
        .agg(
            F.count("*").alias("n_days"),
            F.avg(F.when(F.col("fwd_ret_7d") > 0, 1.0).otherwise(0.0)).alias("win_rate_7d"),
            F.percentile_approx("fwd_ret_7d", 0.5, 1000).alias("median_ret_7d"),
            F.avg(F.when(F.col("fwd_ret_30d") > 0, 1.0).otherwise(0.0)).alias("win_rate_30d"),
            F.percentile_approx("fwd_ret_30d", 0.5, 1000).alias("median_ret_30d"),
            F.percentile_approx("fwd_ret_30d", 0.1, 1000).alias("p10_ret_30d"),
            F.avg(F.when(F.col("fwd_ret_90d") > 0, 1.0).otherwise(0.0)).alias("win_rate_90d"),
            F.percentile_approx("fwd_ret_90d", 0.5, 1000).alias("median_ret_90d"),
        )
    )
    odds_df.coalesce(1).write.mode("overwrite").parquet(OUT_ODDS)

    # Upsert to MongoDB
    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]
    now = datetime.now(timezone.utc)

    reg_coll = db["market_regimes"]
    reg_coll.create_index([("symbol", ASCENDING), ("date", ASCENDING)], unique=True, name="uniq_regime_symbol_date")
    reg_rows = df_out.collect()
    ops = [
        UpdateOne(
            {"symbol": r["symbol"], "date": r["date"]},
            {"$set": {**r.asDict(), "updated_at": now}},
            upsert=True,
        )
        for r in reg_rows
    ]
    for i in range(0, len(ops), 5000):
        reg_coll.bulk_write(ops[i : i + 5000], ordered=False)

    odds_coll = db["valuation_odds"]
    odds_coll.create_index(
        [("symbol", ASCENDING), ("market_health", ASCENDING), ("valuation_label", ASCENDING)],
        unique=True,
        name="uniq_val_bucket",
    )
    odds_rows = [r.asDict() for r in odds_df.collect()]
    # Compute exact non-overlapping 30d independent period count & 95% confidence margin per bucket
    by_bucket_days = defaultdict(list)
    for r in reg_rows:
        if r["fwd_ret_30d"] is not None:
            by_bucket_days[(r["symbol"], r["market_health"], r["valuation_label"])].append(r["date"])

    indep_stats = {}
    for bkey, dates_list in by_bucket_days.items():
        dates_sorted = sorted(dates_list)
        count_indep = 0
        last_dt = None
        for ds in dates_sorted:
            cur_dt = datetime.strptime(ds, "%Y-%m-%d")
            if last_dt is None or (cur_dt - last_dt).days >= 30:
                count_indep += 1
                last_dt = cur_dt
        indep_stats[bkey] = count_indep

    enriched_odds = []
    for od in odds_rows:
        bkey = (od["symbol"], od["market_health"], od["valuation_label"])
        n_indep = max(1, indep_stats.get(bkey, max(1, int(od["n_days"] // 30))))
        p = float(od["win_rate_30d"] or 0.5)
        ci95 = 1.96 * math.sqrt(max(p * (1.0 - p), 0.01) / n_indep)
        enriched_odds.append({**od, "n_indep_30d": n_indep, "ci95_30d": round(ci95, 4), "updated_at": now})

    odds_coll.delete_many({})
    if enriched_odds:
        odds_coll.insert_many(enriched_odds)

    print(f"Stored {len(reg_rows)} daily regime rows and {len(odds_rows)} valuation odds buckets.", flush=True)
    df_out.unpersist()
    client.close()
    spark.stop()


if __name__ == "__main__":
    main()
