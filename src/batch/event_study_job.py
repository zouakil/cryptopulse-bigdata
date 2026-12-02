"""Spark Gold job: Q3 (Macro reaction), Q1 (BTC/ETH/SOL propagation), Q2 (GDELT press lead/lag)."""
import math
import os
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from pymongo import ASCENDING, MongoClient, UpdateOne
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
MONGO_DB = os.getenv("MONGO_DB", "cryptopulse")
HDFS_URI = os.getenv("HDFS_URI", "hdfs://namenode:8020")

IN_1M = f"{HDFS_URI}/cryptopulse/silver/klines_1m"
OUT_EVENT_STUDIES = f"{HDFS_URI}/cryptopulse/gold/event_studies"


def pearson_corr(xs, ys):
    """Compute Pearson correlation for equal-length lists; returns None if degenerate."""
    n = len(xs)
    if n < 3:
        return None
    mx = sum(xs) / n
    my = sum(ys) / n
    num = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    dx = sum((x - mx) ** 2 for x in xs)
    dy = sum((y - my) ** 2 for y in ys)
    den = math.sqrt(dx * dy)
    return num / den if den > 1e-12 else None


def median_val(vals):
    if not vals:
        return None
    s = sorted(vals)
    m = len(s) // 2
    return s[m] if len(s) % 2 == 1 else 0.5 * (s[m - 1] + s[m])


def main():
    spark = (
        SparkSession.builder.appName("event_study_job")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.hadoop.dfs.replication", "1")
        .config("spark.mongodb.read.connection.uri", MONGO_URI)
        .config("spark.mongodb.read.database", MONGO_DB)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]

    # 1. Load macro events + daily regimes
    raw_events = list(
        db["macro_events"].find(
            {},
            {"_id": 0, "event_type": 1, "event_date": 1, "t0_utc": 1, "delta": 1, "direction": 1, "is_unscheduled": 1},
        )
    )
    if not raw_events:
        raise RuntimeError("No macro_events found. Run macro_backfill.py first.")

    btc_regimes = {
        d["date"]: d.get("regime", "Sideways")
        for d in db["market_regimes"].find({"symbol": "BTCUSDT"}, {"_id": 0, "date": 1, "regime": 1})
    }

    real_t0s = []
    event_windows = []
    for ev in raw_events:
        t0 = ev["t0_utc"]
        if t0.tzinfo is None:
            t0 = t0.replace(tzinfo=timezone.utc)
        real_t0s.append(t0)
        event_windows.append(
            {
                "event_key": f"{ev['event_type']}_{ev['event_date']}",
                "event_type": ev["event_type"],
                "event_date": ev["event_date"],
                "t0_ts": int(t0.timestamp()),
                "regime": btc_regimes.get(ev["event_date"], "Sideways"),
                "direction": ev.get("direction") or "inline",
                "delta": float(ev["delta"]) if ev.get("delta") is not None else None,
                "is_unscheduled": bool(ev.get("is_unscheduled", False)),
            }
        )

    # Add matched non-announcement Control windows (7 days before each real event if >=24h away from any real shock)
    for ev in list(event_windows):
        ctrl_ts = ev["t0_ts"] - 7 * 86400
        if all(abs(ctrl_ts - int(rt.timestamp())) >= 24 * 3600 for rt in real_t0s):
            ctrl_dt = datetime.fromtimestamp(ctrl_ts, tz=timezone.utc)
            ctrl_date = ctrl_dt.strftime("%Y-%m-%d")
            event_windows.append(
                {
                    "event_key": f"CTRL_{ev['event_type']}_{ctrl_date}",
                    "event_type": "CTRL",
                    "event_date": ctrl_date,
                    "t0_ts": ctrl_ts,
                    "regime": btc_regimes.get(ctrl_date, "Sideways"),
                    "direction": "control",
                    "delta": 0.0,
                    "is_unscheduled": False,
                }
            )

    # Collect distinct UTC dates needed for Spark partition pruning on HDFS silver/klines_1m
    needed_dates = set()
    for ew in event_windows:
        dt = datetime.fromtimestamp(ew["t0_ts"], tz=timezone.utc)
        for d_off in (-1, 0, 1):
            needed_dates.add((dt + timedelta(days=d_off)).strftime("%Y-%m-%d"))

    klines = (
        spark.read.parquet(IN_1M)
        .filter(F.col("date").cast("string").isin(list(needed_dates)))
        .select("symbol", "open_time", "ret_1m", "quote_volume")
        .withColumn("ts", F.col("open_time").cast("long"))
    )

    ev_schema = T.StructType(
        [
            T.StructField("event_key", T.StringType()),
            T.StructField("event_type", T.StringType()),
            T.StructField("event_date", T.StringType()),
            T.StructField("t0_ts", T.LongType()),
            T.StructField("regime", T.StringType()),
            T.StructField("direction", T.StringType()),
            T.StructField("delta", T.DoubleType()),
            T.StructField("is_unscheduled", T.BooleanType()),
        ]
    )
    ev_df = spark.createDataFrame(event_windows, schema=ev_schema)

    # Join candles within [-24h, +24h] for real events (Q2) and [-2h, +3h] for control (Q3/Q1)
    ev_bound = ev_df.withColumn(
        "win_sec",
        F.when(F.col("event_type") == "CTRL", F.lit(3 * 3600)).otherwise(F.lit(24 * 3600)),
    )
    joined = (
        klines.join(
            F.broadcast(ev_bound),
            (klines["ts"] >= ev_bound["t0_ts"] - ev_bound["win_sec"])
            & (klines["ts"] <= ev_bound["t0_ts"] + ev_bound["win_sec"]),
        )
        .withColumn("rel_min", ((F.col("ts") - F.col("t0_ts")) / 60).cast("int"))
        .withColumn("abs_ret", F.abs(F.col("ret_1m")))
        .select(
            "event_key", "event_type", "event_date", "t0_ts", "regime",
            "direction", "delta", "is_unscheduled", "symbol",
            "rel_min", "ret_1m", "abs_ret", "quote_volume",
        )
        .cache()
    )

    # Pre-event baseline per (event_key, symbol) over [-120, -15]
    pre_base = (
        joined.filter((F.col("rel_min") >= -120) & (F.col("rel_min") <= -15))
        .groupBy("event_key", "symbol")
        .agg(
            F.percentile_approx("abs_ret", 0.5, 500).alias("pre_abs_ret_med"),
            F.percentile_approx("quote_volume", 0.5, 500).alias("pre_qv_med"),
            F.count("*").alias("pre_n"),
        )
        .filter(F.col("pre_n") >= 30)
    )

    intraday = (
        joined.filter((F.col("rel_min") >= -60) & (F.col("rel_min") <= 180))
        .join(pre_base, ["event_key", "symbol"])
        .withColumn(
            "abn_vol",
            F.col("abs_ret") / F.greatest(F.col("pre_abs_ret_med"), F.lit(1e-6)),
        )
        .withColumn(
            "abn_volume",
            F.col("quote_volume") / F.greatest(F.col("pre_qv_med"), F.lit(1.0)),
        )
        .cache()
    )

    study_docs = []
    now = datetime.now(timezone.utc)

    # ---- Q3 Curves: mean & median by (event_type, symbol, regime_group, rel_min) ----
    for regime_filter, regime_label in [(None, "ALL"), ("Bull", "Bull"), ("Bear", "Bear"), ("Sideways", "Sideways")]:
        sub = intraday if regime_filter is None else intraday.filter(F.col("regime") == regime_filter)
        curve_rows = (
            sub.groupBy("event_type", "symbol", "rel_min")
            .agg(
                F.count("*").alias("n_events"),
                F.avg("abs_ret").alias("mean_abs_ret"),
                F.avg("abn_vol").alias("mean_abn_vol"),
                F.percentile_approx("abn_vol", 0.5, 500).alias("med_abn_vol"),
                F.avg("abn_volume").alias("mean_abn_volume"),
                F.percentile_approx("abn_volume", 0.5, 500).alias("med_abn_volume"),
            )
            .collect()
        )
        for r in curve_rows:
            study_docs.append(
                {
                    "study_type": "q3_curve",
                    "key": f"{r['event_type']}|{r['symbol']}|{regime_label}|{r['rel_min']}",
                    "event_type": r["event_type"],
                    "symbol": r["symbol"],
                    "regime": regime_label,
                    "rel_min": int(r["rel_min"]),
                    "n_events": int(r["n_events"]),
                    "mean_abs_ret_bps": float((r["mean_abs_ret"] or 0.0) * 10000.0),
                    "mean_abn_vol": float(r["mean_abn_vol"] or 0.0),
                    "med_abn_vol": float(r["med_abn_vol"] or 0.0),
                    "mean_abn_volume": float(r["mean_abn_volume"] or 0.0),
                    "med_abn_volume": float(r["med_abn_volume"] or 0.0),
                    "updated_at": now,
                }
            )

    # ---- Q3 Boxplots & Q1 First-Reaction Lags (collect [0..60m] shock window rows to Python) ----
    post_rows = (
        intraday.filter((F.col("rel_min") >= 0) & (F.col("rel_min") <= 60))
        .select(
            "event_key", "event_type", "event_date", "regime", "direction",
            "delta", "is_unscheduled", "symbol", "rel_min",
            "ret_1m", "abs_ret", "abn_vol", "abn_volume",
        )
        .collect()
    )

    by_ev_sym = defaultdict(list)
    meta_by_ev = {}
    for r in post_rows:
        ek = r["event_key"]
        meta_by_ev[ek] = (
            r["event_type"], r["event_date"], r["regime"], r["direction"],
            r["delta"], r["is_unscheduled"],
        )
        by_ev_sym[(ek, r["symbol"])].append(
            (
                int(r["rel_min"]),
                float(r["ret_1m"] or 0.0),
                float(r["abs_ret"] or 0.0),
                float(r["abn_vol"] or 0.0),
                float(r["abn_volume"] or 0.0),
            )
        )

    for (ek, sym), pts in by_ev_sym.items():
        pts.sort(key=lambda x: x[0])
        etype, edate, reg, direc, delta, unsch = meta_by_ev[ek]
        w30 = [p for p in pts if 0 <= p[0] <= 30]
        if len(w30) < 15:
            continue
        peak_abn_vol = max(p[3] for p in w30)
        peak_abn_volume = max(p[4] for p in w30)
        mean_abn_vol_30 = sum(p[3] for p in w30) / len(w30)
        mean_abn_volume_30 = sum(p[4] for p in w30) / len(w30)
        peak_abs_ret_bps = max(p[2] for p in w30) * 10000.0
        ret_30m_pct = sum(p[1] for p in w30) * 100.0

        study_docs.append(
            {
                "study_type": "q3_box",
                "key": f"{ek}|{sym}",
                "event_key": ek,
                "event_type": etype,
                "event_date": edate,
                "regime": reg,
                "direction": direc,
                "delta": delta,
                "is_unscheduled": unsch,
                "symbol": sym,
                "peak_abn_vol": peak_abn_vol,
                "peak_abn_volume": peak_abn_volume,
                "mean_abn_vol_30": mean_abn_vol_30,
                "mean_abn_volume_30": mean_abn_volume_30,
                "peak_abs_ret_bps": peak_abs_ret_bps,
                "ret_30m_pct": ret_30m_pct,
                "updated_at": now,
            }
        )

        if etype != "CTRL":
            t_first_vol = next((p[0] for p in w30 if p[3] >= 3.0), None)
            t_first_qv = next((p[0] for p in w30 if p[4] >= 2.5), None)
            t_peak_qv = max(w30, key=lambda p: p[4])[0]
            ret_0_bps = next((p[1] * 10000.0 for p in w30 if p[0] == 0), None)
            ret_5m_pct = sum(p[1] for p in w30 if 0 <= p[0] < 5) * 100.0
            study_docs.append(
                {
                    "study_type": "q1_lag_box",
                    "key": f"{ek}|{sym}",
                    "event_key": ek,
                    "event_type": etype,
                    "event_date": edate,
                    "regime": reg,
                    "symbol": sym,
                    "t_first_vol": t_first_vol,
                    "t_first_qv": t_first_qv,
                    "t_peak_qv": t_peak_qv,
                    "ret_0_bps": ret_0_bps,
                    "ret_5m_pct": ret_5m_pct,
                    "updated_at": now,
                }
            )

    # ---- Q1 Lead-Lag Cross-Correlation: BTCUSDT(t) vs ETHUSDT / SOLUSDT(t + lag) ----
    # Group minute maps per (event_key, symbol) -> {rel_min: (ret_1m, abn_vol)}
    ev_sym_map = {
        (ek, sym): {p[0]: (p[1], p[3]) for p in pts}
        for (ek, sym), pts in by_ev_sym.items()
        if meta_by_ev[ek][0] != "CTRL"
    }
    real_event_keys = [ew["event_key"] for ew in event_windows if ew["event_type"] != "CTRL"]
    for target_sym in ("ETHUSDT", "SOLUSDT"):
        for lag in range(-5, 16):
            ret_x, ret_y = [], []
            vol_x, vol_y = [], []
            for ek in real_event_keys:
                b_map = ev_sym_map.get((ek, "BTCUSDT"))
                t_map = ev_sym_map.get((ek, target_sym))
                if not b_map or not t_map:
                    continue
                for m in range(0, 46):
                    if m in b_map and (m + lag) in t_map:
                        ret_x.append(b_map[m][0])
                        ret_y.append(t_map[m + lag][0])
                        vol_x.append(b_map[m][1])
                        vol_y.append(t_map[m + lag][1])
            study_docs.append(
                {
                    "study_type": "q1_xcorr",
                    "key": f"BTCUSDT->{target_sym}|{lag}",
                    "leader": "BTCUSDT",
                    "follower": target_sym,
                    "lag_min": lag,
                    "n_pairs": len(ret_x),
                    "ret_corr": pearson_corr(ret_x, ret_y),
                    "vol_corr": pearson_corr(vol_x, vol_y),
                    "updated_at": now,
                }
            )

    # ---- Q2 Press Lead/Lag (GDELT 15m vs Binance 15m volatility) ----
    news_rows = list(
        db["news_timeline"].find(
            {},
            {"_id": 0, "query_group": 1, "timestamp": 1, "article_count": 1, "share_pct": 1, "avg_tone": 1},
        )
    )
    if news_rows:
        news_by_qg_ts = {}
        for nr in news_rows:
            ts = nr["timestamp"]
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            news_by_qg_ts[(nr["query_group"], int(ts.timestamp()) // 900 * 900)] = nr

        # Aggregate real events' 1m candles into 15-minute buckets [-24h, +24h]
        real_15m = (
            joined.filter(F.col("event_type") != "CTRL")
            .withColumn("bucket_15m", F.floor(F.col("rel_min") / 15) * 15)
            .withColumn("r2", F.coalesce(F.col("ret_1m") * F.col("ret_1m"), F.lit(0.0)))
            .groupBy("event_key", "event_type", "t0_ts", "symbol", "bucket_15m")
            .agg(
                F.sqrt(F.sum("r2")).alias("vol_15m"),
                F.sum("quote_volume").alias("qv_15m"),
            )
            .collect()
        )

        # Normalize per (event_key, symbol) using pre-event [-1440, -180] median
        ev_sym_15m = defaultdict(dict)
        ev_types = {}
        ev_t0s = {}
        for r in real_15m:
            ek = r["event_key"]
            ev_types[ek] = r["event_type"]
            ev_t0s[ek] = int(r["t0_ts"])
            ev_sym_15m[(ek, r["symbol"])][int(r["bucket_15m"])] = (
                float(r["vol_15m"] or 0.0),
                float(r["qv_15m"] or 0.0),
            )

        q2_curves = defaultdict(list)
        q2_pairs = defaultdict(lambda: ([], []))  # (qg, symbol, lag_15m) -> (vol_ratios, news_ratios)

        for (ek, sym), bmap in ev_sym_15m.items():
            pre_vols = [v[0] for m, v in bmap.items() if -1440 <= m <= -180]
            if len(pre_vols) < 6:
                pre_vols = [v[0] for m, v in bmap.items() if -120 <= m <= -30]
            base_vol = median_val(pre_vols)
            if not base_vol or base_vol <= 1e-9:
                continue
            t0_aligned = (ev_t0s[ek] // 900) * 900
            etype = ev_types[ek]

            for qgroup in ("macro_anticipation", "crypto_reaction"):
                news_vals = {}
                for m in range(-720, 721, 15):
                    ts_bucket = t0_aligned + m * 60
                    nr = news_by_qg_ts.get((qgroup, ts_bucket))
                    if nr is not None:
                        news_vals[m] = (float(nr["article_count"]), nr.get("avg_tone"))
                pre_news = [v[0] for m, v in news_vals.items() if -720 <= m <= -180]
                if len(pre_news) < 6:
                    pre_news = [v[0] for m, v in news_vals.items() if -120 <= m <= -30]
                if len(pre_news) < 4:
                    continue
                base_news = max(median_val(pre_news) or 1.0, 1.0)

                for m in range(-720, 721, 15):
                    if m in bmap and m in news_vals:
                        v_ratio = bmap[m][0] / base_vol
                        n_ratio = news_vals[m][0] / base_news
                        q2_curves[(qgroup, etype, sym, m)].append(
                            (v_ratio, n_ratio, news_vals[m][0], news_vals[m][1])
                        )
                        q2_curves[(qgroup, "ALL", sym, m)].append(
                            (v_ratio, n_ratio, news_vals[m][0], news_vals[m][1])
                        )

                # Cross-correlation vol(t) vs news(t + lag * 15m), lag in [-8 .. +8] (-2h .. +2h)
                for lag_15 in range(-8, 9):
                    xs, ys = q2_pairs[(qgroup, sym, lag_15)]
                    for m in range(-120, 121, 15):
                        m_news = m + lag_15 * 15
                        if m in bmap and m_news in news_vals:
                            xs.append(bmap[m][0] / base_vol)
                            ys.append(news_vals[m_news][0] / base_news)

        for (qg, etype, sym, m), pts in q2_curves.items():
            tones = [p[3] for p in pts if p[3] is not None]
            study_docs.append(
                {
                    "study_type": "q2_curve",
                    "key": f"{qg}|{etype}|{sym}|{m}",
                    "query_group": qg,
                    "event_type": etype,
                    "symbol": sym,
                    "rel_15m": m,
                    "n_events": len(pts),
                    "mean_vol_ratio": sum(p[0] for p in pts) / len(pts),
                    "mean_news_ratio": sum(p[1] for p in pts) / len(pts),
                    "mean_articles": sum(p[2] for p in pts) / len(pts),
                    "mean_tone": (sum(tones) / len(tones)) if tones else None,
                    "updated_at": now,
                }
            )

        for (qg, sym, lag_15), (xs, ys) in q2_pairs.items():
            study_docs.append(
                {
                    "study_type": "q2_xcorr",
                    "key": f"{qg}|{sym}|{lag_15}",
                    "query_group": qg,
                    "symbol": sym,
                    "lag_15m": lag_15,
                    "lag_minutes": lag_15 * 15,
                    "n_pairs": len(xs),
                    "corr": pearson_corr(xs, ys),
                    "updated_at": now,
                }
            )

    # Save Gold event_studies to MongoDB + HDFS Parquet
    es_coll = db["event_studies"]
    es_coll.create_index([("study_type", ASCENDING), ("key", ASCENDING)], unique=True, name="uniq_event_study")
    es_coll.delete_many({})
    for i in range(0, len(study_docs), 5000):
        es_coll.insert_many(study_docs[i : i + 5000], ordered=False)

    # Write clean Parquet summary to HDFS Gold layer
    summary_docs = [
        {
            "study_type": d["study_type"],
            "key": d["key"],
            "symbol": d.get("symbol"),
            "event_type": d.get("event_type"),
        }
        for d in study_docs
    ]
    if summary_docs:
        spark.createDataFrame(summary_docs).coalesce(1).write.mode("overwrite").parquet(OUT_EVENT_STUDIES)

    print(f"Stored {len(study_docs)} event study records in {MONGO_DB}.event_studies and {OUT_EVENT_STUDIES}", flush=True)
    joined.unpersist()
    intraday.unpersist()
    client.close()
    spark.stop()


if __name__ == "__main__":
    main()
