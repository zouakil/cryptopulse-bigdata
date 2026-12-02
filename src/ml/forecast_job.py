"""Gold Unified AI Job: Multivariate Chronos-2 (LoRA GPU + Lagged FRED + FinBERT + Regimes)."""
from __future__ import annotations

import argparse
import gc
import logging
import math
import os
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import torch
from chronos import BaseChronosPipeline
from chronos.chronos2.preprocess import from_data_frame
from dotenv import load_dotenv
from pymongo import ASCENDING, MongoClient, UpdateOne
from sklearn.metrics import roc_auc_score

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.common.hdfs_bronze import save_gold_json  # noqa: E402

load_dotenv()

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "cryptopulse")
SYMBOLS = [s.strip().upper() for s in os.getenv("SYMBOLS", "btcusdt,ethusdt,solusdt").split(",") if s.strip()]
CHRONOS2_MODEL = os.getenv("CHRONOS2_MODEL", "amazon/chronos-2")
SPLIT_DATE = os.getenv("ML_SPLIT_DATE", "2025-01-01")
EMBARGO_DAYS = 14

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("forecast_job")

KNOWN_FUT_COLS = ["day_of_week", "is_weekend", "is_scheduled_macro_day"]

DRIVER_GROUPS: dict[str, list[str]] = {
    "price_technicals": [
        "ret_1d", "ret_3d", "ret_7d", "ret_30d", "rsi_14", "macd_hist",
        "bb_pos", "atr_pct", "realized_vol", "close_to_sma50", "mayer_multiple",
        "price_pct_365d", "drawdown_ath_pct", "volume_z_30d",
    ],
    "market_regime": ["regime_ord", "health_ord", "val_ord"],
    "macro_fred_lagged": [
        "dff_val", "dff_chg_30d", "t10y2y_val", "cpi_chg_30d",
        "vix_val", "vix_chg_7d", "dxy_val", "dxy_chg_30d",
        "hy_spread_val", "dgs10_val", "dgs2_val", "m2_chg_30d", "walcl_chg_30d",
    ],
    "finbert_news": [
        "coin_finbert", "coin_finbert_7d", "macro_finbert", "macro_finbert_7d",
        "news_articles_7d", "news_tone_7d", "macro_news_tone_7d",
    ],
    "btc_cross_asset": ["btc_ret_1d", "btc_ret_7d", "btc_vol_z_30d"],
}

ALL_PAST_COV_COLS = [c for cols in DRIVER_GROUPS.values() for c in cols]

REGIME_ORD = {"Bear": -1.0, "Sideways": 0.0, "Bull": 1.0}
HEALTH_ORD = {
    "Panic / Capitulation": -2.0,
    "High Stress": -1.5,
    "Bear / Downtrend": -1.0,
    "Neutral / Sideways": 0.0,
    "Calm / Bull": 1.0,
    "Euphoria / Overheated": 1.5,
}
VAL_ORD = {
    "Deep Discount": -2.0,
    "Cheap": -1.0,
    "Fair Value": 0.0,
    "Extended": 1.0,
    "Overheated": 2.0,
}


def compute_rsi(series: pd.Series, period: int = 14) -> pd.Series:
    delta = series.diff()
    gain = delta.clip(lower=0.0).rolling(period).mean()
    loss = (-delta.clip(upper=0.0)).rolling(period).mean()
    rs = gain / loss.replace(0.0, np.nan)
    return 100.0 - (100.0 / (1.0 + rs))


def build_multivariate_panel(db) -> tuple[pd.DataFrame, set[str]]:
    """Build daily regular panel across all coins with point-in-time FRED lags & FinBERT sentiment."""
    scheduled_macro_dates = {
        d["event_date"]
        for d in db["macro_events"].find({"is_unscheduled": {"$ne": True}}, {"_id": 0, "event_date": 1})
        if d.get("event_date")
    }

    # Load FinBERT daily sentiment per coin/macro + GDELT article volume/tone
    fin_docs = list(db["news_sentiment_daily"].find({}, {"_id": 0, "date": 1, "scope": 1, "finbert_mean": 1, "n_articles": 1}))
    fin_map: dict[tuple[str, str], tuple[float, int]] = {}
    for fd in fin_docs:
        fin_map[(fd["date"], fd["scope"])] = (float(fd.get("finbert_mean", 0.0)), int(fd.get("n_articles", 0)))

    tl_docs = list(
        db["news_timeline"].find(
            {}, {"_id": 0, "query_group": 1, "timestamp": 1, "article_count": 1, "avg_tone": 1}
        )
    )
    tl_crypto_df = pd.DataFrame(columns=["date", "news_articles", "news_tone"])
    tl_macro_df = pd.DataFrame(columns=["date", "macro_news_tone"])
    if tl_docs:
        ndf = pd.DataFrame(tl_docs)
        ndf["date"] = pd.to_datetime(ndf["timestamp"], utc=True).dt.strftime("%Y-%m-%d")
        tl_crypto_df = (
            ndf[ndf["query_group"] == "crypto_reaction"]
            .groupby("date", as_index=False)
            .agg(news_articles=("article_count", "sum"), news_tone=("avg_tone", "mean"))
        )
        tl_macro_df = (
            ndf[ndf["query_group"] == "macro_anticipation"]
            .groupby("date", as_index=False)
            .agg(macro_news_tone=("avg_tone", "mean"))
        )

    frames: list[pd.DataFrame] = []
    for sym in SYMBOLS:
        reg_docs = list(db["market_regimes"].find({"symbol": sym}, {"_id": 0}).sort("date", ASCENDING))
        if not reg_docs:
            continue
        raw = pd.DataFrame(reg_docs)
        raw["timestamp"] = pd.to_datetime(raw["date"])
        raw = raw.drop_duplicates(subset=["timestamp"]).sort_values("timestamp").set_index("timestamp")
        full_idx = pd.date_range(raw.index.min(), raw.index.max(), freq="D")
        df = raw.reindex(full_idx).ffill().reset_index().rename(columns={"index": "timestamp"})
        df["date"] = df["timestamp"].dt.strftime("%Y-%m-%d")
        df["item_id"] = sym

        # Strict causal price/technical features (evaluated solely from data <= t)
        df["close"] = df["close"].astype(float)
        df["realized_vol"] = df["realized_vol"].fillna(0.01).astype(float).clip(lower=1e-4)
        df["ret_1d"] = df["close"].pct_change().fillna(0.0)
        df["ret_3d"] = df["close"].pct_change(3).fillna(0.0)
        df["ret_7d"] = df["close"].pct_change(7).fillna(0.0)
        df["ret_30d"] = df["close"].pct_change(30).fillna(0.0)
        df["rsi_14"] = compute_rsi(df["close"]).fillna(50.0)

        ema12 = df["close"].ewm(span=12, adjust=False).mean()
        ema26 = df["close"].ewm(span=26, adjust=False).mean()
        macd = (ema12 - ema26) / df["close"].replace(0.0, np.nan)
        df["macd_hist"] = (macd - macd.ewm(span=9, adjust=False).mean()).fillna(0.0)

        ma20 = df["close"].rolling(20).mean()
        sd20 = df["close"].rolling(20).std().replace(0.0, np.nan)
        df["bb_pos"] = ((df["close"] - ma20) / (2.0 * sd20)).clip(-3.0, 3.0).fillna(0.0)

        daily_range = ((df["high"] - df["low"]) / df["open"].replace(0.0, np.nan)).fillna(0.0)
        df["atr_pct"] = daily_range.rolling(14, min_periods=1).mean().fillna(0.0)
        df["close_to_sma50"] = ((df["close"] / df["sma_50"]) - 1.0).fillna(0.0)
        df["mayer_multiple"] = df["mayer_multiple"].fillna(1.0)
        df["price_pct_365d"] = df["price_pct_365d"].fillna(50.0)
        df["drawdown_ath_pct"] = df["drawdown_ath_pct"].fillna(0.0)
        df["vol_z_30d"] = df["vol_z_30d"].fillna(0.0)
        df["volume_z_30d"] = df["volume_z_30d"].fillna(0.0)

        # Market state ordinals
        df["regime_ord"] = df["regime"].map(REGIME_ORD).fillna(0.0)
        df["health_ord"] = df["market_health"].map(HEALTH_ORD).fillna(0.0)
        df["val_ord"] = df["valuation_label"].map(VAL_ORD).fillna(0.0)
        df["is_stress_day"] = df["market_health"].isin(["High Stress", "Panic / Capitulation"]).astype(int)

        # Point-in-time FRED macro features (already publication-lagged in market_regimes by regime_job)
        df["dff_val"] = df["DFF"].ffill().bfill().fillna(0.0)
        df["dff_chg_30d"] = df["dff_val"].diff(30).fillna(0.0)
        df["t10y2y_val"] = df["T10Y2Y"].ffill().bfill().fillna(0.0)
        cpi_s = df["CPIAUCSL"].ffill().bfill().replace(0.0, np.nan)
        df["cpi_chg_30d"] = cpi_s.pct_change(30).fillna(0.0)
        df["vix_val"] = df["VIXCLS"].ffill().bfill().fillna(20.0) if "VIXCLS" in df.columns else 20.0
        df["vix_chg_7d"] = df["vix_val"].diff(7).fillna(0.0)
        df["dxy_val"] = df["DTWEXBGS"].ffill().bfill().fillna(100.0) if "DTWEXBGS" in df.columns else 100.0
        df["dxy_chg_30d"] = df["dxy_val"].pct_change(30).fillna(0.0)
        df["hy_spread_val"] = df["BAMLH0A0HYM2"].ffill().bfill().fillna(4.0) if "BAMLH0A0HYM2" in df.columns else 4.0
        df["dgs10_val"] = df["DGS10"].ffill().bfill().fillna(3.5) if "DGS10" in df.columns else 3.5
        df["dgs2_val"] = df["DGS2"].ffill().bfill().fillna(3.5) if "DGS2" in df.columns else 3.5
        m2_s = df["M2SL"].ffill().bfill().replace(0.0, np.nan) if "M2SL" in df.columns else pd.Series(1.0, index=df.index)
        df["m2_chg_30d"] = m2_s.pct_change(30).replace([np.inf, -np.inf], np.nan).fillna(0.0)
        walcl_s = df["WALCL"].ffill().bfill().replace(0.0, np.nan) if "WALCL" in df.columns else pd.Series(1.0, index=df.index)
        df["walcl_chg_30d"] = walcl_s.pct_change(30).replace([np.inf, -np.inf], np.nan).fillna(0.0)

        # News: FinBERT per coin + Macro FinBERT + GDELT timeline
        df = df.merge(tl_crypto_df, on="date", how="left").merge(tl_macro_df, on="date", how="left")
        df["news_articles_7d"] = df["news_articles"].fillna(0.0).rolling(7, min_periods=1).mean()
        df["news_tone_7d"] = df["news_tone"].fillna(0.0).rolling(7, min_periods=1).mean()
        df["macro_news_tone_7d"] = df["macro_news_tone"].fillna(0.0).rolling(7, min_periods=1).mean()

        coin_fb = [
            fin_map.get((d, sym), fin_map.get((d, "CRYPTO"), (0.0, 0)))[0]
            for d in df["date"]
        ]
        macro_fb = [fin_map.get((d, "MACRO"), (0.0, 0))[0] for d in df["date"]]
        df["coin_finbert"] = pd.Series(coin_fb, index=df.index).astype(float)
        df["coin_finbert_7d"] = df["coin_finbert"].rolling(7, min_periods=1).mean()
        df["macro_finbert"] = pd.Series(macro_fb, index=df.index).astype(float)
        df["macro_finbert_7d"] = df["macro_finbert"].rolling(7, min_periods=1).mean()

        # Known future calendar covariates
        df["day_of_week"] = df["timestamp"].dt.day_of_week.astype(float)
        df["is_weekend"] = (df["day_of_week"] >= 5).astype(float)
        df["is_scheduled_macro_day"] = df["date"].isin(scheduled_macro_dates).astype(float)
        frames.append(df)

    panel = pd.concat(frames, ignore_index=True)

    # Cross-asset BTC leadership covariates aligned on timestamp
    btc_ref = panel[panel["item_id"] == "BTCUSDT"][["timestamp", "ret_1d", "ret_7d", "vol_z_30d"]].rename(
        columns={"ret_1d": "btc_ret_1d", "ret_7d": "btc_ret_7d", "vol_z_30d": "btc_vol_z_30d"}
    )
    panel = panel.merge(btc_ref, on="timestamp", how="left")
    for c in ("btc_ret_1d", "btc_ret_7d", "btc_vol_z_30d"):
        panel[c] = panel[c].fillna(0.0)

    # Forward stress realization label used strictly during post-prediction evaluation (NEVER passed as input)
    panel = panel.sort_values(["item_id", "timestamp"]).reset_index(drop=True)
    panel["fwd_stress_7d"] = (
        panel.groupby("item_id")["is_stress_day"]
        .transform(lambda s: s.shift(-1).rolling(7, min_periods=1).max().shift(-6))
    )
    return panel, scheduled_macro_dates


def _future_calendar_df(symbols: list[str], start_ts: pd.Timestamp, steps: int, freq: str, macro_dates: set[str]) -> pd.DataFrame:
    ts_range = pd.date_range(start_ts, periods=steps, freq=freq)
    rows = []
    for sym in symbols:
        for ts in ts_range:
            rows.append(
                {
                    "item_id": sym,
                    "timestamp": ts,
                    "day_of_week": float(ts.day_of_week),
                    "is_weekend": float(ts.day_of_week >= 5),
                    "is_scheduled_macro_day": float(ts.strftime("%Y-%m-%d") in macro_dates),
                }
            )
    return pd.DataFrame(rows)


def _model_input_cols() -> list[str]:
    return list(dict.fromkeys(["item_id", "timestamp", "close", "vol_z_30d", *ALL_PAST_COV_COLS, *KNOWN_FUT_COLS]))


def _fit_chronos2_lora(base_pipe: Any, train_df: pd.DataFrame, num_steps: int, pred_len: int, tmp_dir: str) -> Any:
    inputs = from_data_frame(
        train_df[_model_input_cols()].copy(),
        target_columns=["close", "vol_z_30d"],
        prediction_length=pred_len,
        known_covariates_names=KNOWN_FUT_COLS,
        use_target_encoding=False,
        validate_inputs=True,
    )
    return base_pipe.fit(
        inputs=inputs,
        prediction_length=pred_len,
        finetune_mode="lora",
        context_length=256,
        learning_rate=1e-5,
        num_steps=num_steps,
        batch_size=16,
        output_dir=tmp_dir,
        remove_printer_callback=True,
    )


def _predict_window(pipe: Any, ctx_df: pd.DataFrame, fut_df: pd.DataFrame, pred_len: int) -> pd.DataFrame:
    return pipe.predict_df(
        ctx_df[_model_input_cols()].copy(),
        future_df=fut_df,
        prediction_length=pred_len,
        quantile_levels=[0.1, 0.25, 0.5, 0.75, 0.9],
        cross_learning=True,
        target=["close", "vol_z_30d"],
        validate_inputs=True,
    )


def _safe_auc(y_true: list[int], y_score: list[float]) -> float | None:
    if len(set(y_true)) < 2:
        return None
    return round(float(roc_auc_score(y_true, y_score)), 4)


def evaluate_purged_daily(
    eval_pipe: Any,
    panel: pd.DataFrame,
    macro_dates: set[str],
    train_end_ts: pd.Timestamp,
    split_ts: pd.Timestamp,
) -> dict[str, dict[str, Any]]:
    """Run strictly non-overlapping 14d walk-forward evaluation after 14d embargo gap."""
    max_ts = panel["timestamp"].max()
    anchors: list[pd.Timestamp] = []
    cur = split_ts
    while cur + timedelta(days=14) <= max_ts:
        anchors.append(cur)
        cur += timedelta(days=14)

    log.info("Purged out-of-sample evaluation: train <= %s | 14d embargo | %d non-overlapping 14d windows (%s .. %s)",
             train_end_ts.strftime("%Y-%m-%d"), len(anchors), split_ts.strftime("%Y-%m-%d"), max_ts.strftime("%Y-%m-%d"))

    # Pre-embargo thresholds strictly from training data <= train_end_ts (zero test peeking)
    train_sub = panel[panel["timestamp"] <= train_end_ts]
    tr_scores: dict[str, list[float]] = {s: [] for s in SYMBOLS}
    tr_labels: dict[str, list[int]] = {s: [] for s in SYMBOLS}
    tr_cur = train_end_ts - timedelta(days=14 * 16)
    while tr_cur + timedelta(days=14) <= train_end_ts:
        ctx_t = panel[(panel["timestamp"] <= tr_cur) & (panel["timestamp"] > tr_cur - timedelta(days=260))].copy()
        syms_t = [s for s in SYMBOLS if len(ctx_t[ctx_t["item_id"] == s]) >= 60]
        if syms_t:
            ctx_t = ctx_t[ctx_t["item_id"].isin(syms_t)].sort_values(["item_id", "timestamp"])
            fut_t = _future_calendar_df(syms_t, tr_cur + timedelta(days=1), 14, "D", macro_dates)
            pr_t = _predict_window(eval_pipe, ctx_t, fut_t, 14)
            for s in syms_t:
                ar = ctx_t[ctx_t["item_id"] == s].iloc[-1]
                pv_t = pr_t[(pr_t["item_id"] == s) & (pr_t["target_name"] == "vol_z_30d")].sort_values("timestamp")
                if pd.notna(ar.get("fwd_stress_7d")) and len(pv_t) >= 7:
                    tr_labels[s].append(int(ar["fwd_stress_7d"] >= 1))
                    tr_scores[s].append(float(pv_t["0.75"].iloc[:7].max()))
        tr_cur += timedelta(days=14)

    vol_thresh: dict[str, float] = {}
    naive_up_bias: dict[str, bool] = {}
    for sym in SYMBOLS:
        s_tr = train_sub[train_sub["item_id"] == sym]
        ret14_tr = s_tr["close"].shift(-14) > s_tr["close"]
        naive_up_bias[sym] = bool(ret14_tr.dropna().mean() >= 0.5)
        sc_list = tr_scores[sym]
        lb_list = tr_labels[sym]
        best_thr = 0.85
        if len(sc_list) >= 8 and len(set(lb_list)) == 2:
            best_score = -1.0
            for q in np.linspace(0.35, 0.85, 21):
                cand = float(np.quantile(sc_list, q))
                tp = sum(1 for y, sc in zip(lb_list, sc_list) if y == 1 and sc >= cand)
                fp = sum(1 for y, sc in zip(lb_list, sc_list) if y == 0 and sc >= cand)
                fn = sum(1 for y, sc in zip(lb_list, sc_list) if y == 1 and sc < cand)
                f1 = (2 * tp) / max(1, 2 * tp + fp + fn)
                rec = tp / max(1, tp + fn)
                obj = f1 + 0.25 * rec
                if obj > best_score:
                    best_score = obj
                    best_thr = cand
        vol_thresh[sym] = round(best_thr, 4)

    per_sym: dict[str, dict[str, Any]] = {
        sym: {
            "maes_model": [], "maes_naive": [], "covs": [],
            "dir_hits": [], "naive_dir_hits": [],
            "risk_y": [], "risk_score": [], "risk_pred": [], "naive_risk_pred": [],
            "eval_trajectory": [],
            "vol_thresh": vol_thresh[sym],
        }
        for sym in SYMBOLS
    }

    for anchor in anchors:
        ctx = panel[(panel["timestamp"] <= anchor) & (panel["timestamp"] > anchor - timedelta(days=260))].copy()
        ctx_syms = [s for s in SYMBOLS if len(ctx[ctx["item_id"] == s]) >= 60]
        if not ctx_syms:
            continue
        ctx = ctx[ctx["item_id"].isin(ctx_syms)].sort_values(["item_id", "timestamp"])
        fut = _future_calendar_df(ctx_syms, anchor + timedelta(days=1), 14, "D", macro_dates)
        pred = _predict_window(eval_pipe, ctx, fut, 14)

        for sym in ctx_syms:
            anchor_row = ctx[ctx["item_id"] == sym].iloc[-1]
            anchor_close = float(anchor_row["close"])
            fut_actual = panel[(panel["item_id"] == sym) & (panel["timestamp"] > anchor) & (panel["timestamp"] <= anchor + timedelta(days=14))].sort_values("timestamp")
            if len(fut_actual) < 14:
                continue

            p_close = pred[(pred["item_id"] == sym) & (pred["target_name"] == "close")].sort_values("timestamp")
            p_vol = pred[(pred["item_id"] == sym) & (pred["target_name"] == "vol_z_30d")].sort_values("timestamp")
            if len(p_close) < 14:
                continue

            act_vals = fut_actual["close"].to_numpy(dtype=float)
            p10 = p_close["0.1"].to_numpy(dtype=float)
            p50 = p_close["0.5"].to_numpy(dtype=float)
            p90 = p_close["0.9"].to_numpy(dtype=float)

            st = per_sym[sym]
            st["maes_model"].append(float(np.mean(np.abs(act_vals - p50))))
            st["maes_naive"].append(float(np.mean(np.abs(act_vals - anchor_close))))
            st["covs"].append(float(np.mean((act_vals >= p10) & (act_vals <= p90))))

            actual_up = bool(act_vals[-1] > anchor_close)
            pred_up = bool(p50[-1] > anchor_close)
            st["dir_hits"].append(int(actual_up == pred_up))
            st["naive_dir_hits"].append(int(actual_up == naive_up_bias[sym]))

            # 7d turbulence check (first 7 days of window using standardized vol_z_30d upper quartile)
            if pd.notna(anchor_row.get("fwd_stress_7d")):
                actual_stress = int(anchor_row["fwd_stress_7d"] >= 1)
                peak_volz_7d = float(p_vol["0.75"].iloc[:7].max()) if len(p_vol) >= 7 else 0.0
                pred_stress = int(peak_volz_7d >= vol_thresh[sym])
                naive_stress = int(anchor_row["is_stress_day"])
                st["risk_y"].append(actual_stress)
                st["risk_score"].append(peak_volz_7d)
                st["risk_pred"].append(pred_stress)
                st["naive_risk_pred"].append(naive_stress)

            for idx_d in range(14):
                st["eval_trajectory"].append(
                    {
                        "timestamp": fut_actual["timestamp"].iloc[idx_d].to_pydatetime().replace(tzinfo=timezone.utc),
                        "actual": round(float(act_vals[idx_d]), 2),
                        "p10": round(float(p10[idx_d]), 2),
                        "p50": round(float(p50[idx_d]), 2),
                        "p90": round(float(p90[idx_d]), 2),
                        "anchor": anchor.strftime("%Y-%m-%d"),
                    }
                )

    out: dict[str, dict[str, Any]] = {}
    for sym, st in per_sym.items():
        n_win = len(st["maes_model"])
        mae_m = float(np.mean(st["maes_model"])) if n_win else None
        mae_n = float(np.mean(st["maes_naive"])) if n_win else None
        skill = ((1.0 - mae_m / mae_n) * 100.0) if (mae_m is not None and mae_n and mae_n > 0) else 0.0
        cov = float(np.mean(st["covs"])) if n_win else None
        dir_hit = float(np.mean(st["dir_hits"])) if n_win else None
        naive_dir = float(np.mean(st["naive_dir_hits"])) if n_win else None
        dir_ci95 = (1.96 * math.sqrt(0.25 / n_win)) if n_win else None

        ry = st["risk_y"]
        rp = st["risk_pred"]
        nrp = st["naive_risk_pred"]
        n_turb = sum(ry)
        n_calm = len(ry) - n_turb
        n_caught = sum(1 for y, p in zip(ry, rp) if y == 1 and p == 1)
        n_fp = sum(1 for y, p in zip(ry, rp) if y == 0 and p == 1)
        calm_ok = sum(1 for y, p in zip(ry, rp) if y == 0 and p == 0)
        naive_caught = sum(1 for y, p in zip(ry, nrp) if y == 1 and p == 1)
        naive_fp = sum(1 for y, p in zip(ry, nrp) if y == 0 and p == 1)

        out[sym] = {
            "split_date": SPLIT_DATE,
            "embargo_days": EMBARGO_DAYS,
            "train_end_date": train_end_ts.strftime("%Y-%m-%d"),
            "windows": n_win,
            "test_days_covered": n_win * 14,
            "mae_model": round(mae_m, 2) if mae_m is not None else None,
            "mae_naive": round(mae_n, 2) if mae_n is not None else None,
            "mae_skill_pct": round(skill, 2),
            "p10_p90_coverage": round(cov, 4) if cov is not None else None,
            "dir_hit_rate": round(dir_hit, 4) if dir_hit is not None else None,
            "dir_ci95": round(dir_ci95, 4) if dir_ci95 is not None else None,
            "naive_dir_rate": round(naive_dir, 4) if naive_dir is not None else None,
            "risk_windows": len(ry),
            "n_turbulent": int(n_turb),
            "n_caught": int(n_caught),
            "n_false_alarms": int(n_fp),
            "n_calm": int(n_calm),
            "calm_ok": int(calm_ok),
            "naive_caught": int(naive_caught),
            "naive_false_alarms": int(naive_fp),
            "risk_auc": _safe_auc(ry, st["risk_score"]),
            "vol_thresh": round(st["vol_thresh"], 6),
            "eval_trajectory": st["eval_trajectory"][-168:],  # Last 12 non-overlapping 14d blocks (168 days)
        }
    return out


def compute_driver_attribution(pipe: Any, panel: pd.DataFrame, macro_dates: set[str]) -> dict[str, list[dict[str, Any]]]:
    """Measure feature-group sensitivity directly on Chronos-2 predictions over recent anchors."""
    max_ts = panel["timestamp"].max()
    anchors = [max_ts - timedelta(days=d) for d in (70, 56, 42, 28, 14)]
    baseline_preds: dict[pd.Timestamp, pd.DataFrame] = {}

    for anc in anchors:
        ctx = panel[(panel["timestamp"] <= anc) & (panel["timestamp"] > anc - timedelta(days=260))].copy()
        ctx_syms = [s for s in SYMBOLS if len(ctx[ctx["item_id"] == s]) >= 60]
        if len(ctx_syms) < len(SYMBOLS):
            continue
        fut = _future_calendar_df(ctx_syms, anc + timedelta(days=1), 14, "D", macro_dates)
        baseline_preds[anc] = _predict_window(pipe, ctx, fut, 14)

    raw_imp: dict[str, dict[str, float]] = {sym: {grp: 0.0 for grp in DRIVER_GROUPS} for sym in SYMBOLS}
    for grp, cols in DRIVER_GROUPS.items():
        for anc, base_df in baseline_preds.items():
            ctx = panel[(panel["timestamp"] <= anc) & (panel["timestamp"] > anc - timedelta(days=260))].copy()
            for c in cols:
                # Replace group signal with within-symbol median (ablation)
                ctx[c] = ctx.groupby("item_id")[c].transform("median")
            fut = _future_calendar_df(SYMBOLS, anc + timedelta(days=1), 14, "D", macro_dates)
            if grp == "macro_calendar":
                fut["is_scheduled_macro_day"] = 0.0
            abl_df = _predict_window(pipe, ctx, fut, 14)
            for sym in SYMBOLS:
                b_c = base_df[(base_df["item_id"] == sym) & (base_df["target_name"] == "close")]["0.5"].to_numpy(dtype=float)
                a_c = abl_df[(abl_df["item_id"] == sym) & (abl_df["target_name"] == "close")]["0.5"].to_numpy(dtype=float)
                if len(b_c) and len(a_c):
                    rel_shift = float(np.mean(np.abs(a_c - b_c) / np.maximum(np.abs(b_c), 1.0)))
                    raw_imp[sym][grp] += rel_shift

    out: dict[str, list[dict[str, Any]]] = {}
    for sym in SYMBOLS:
        tot = sum(raw_imp[sym].values()) or 1.0
        out[sym] = sorted(
            [
                {"group": grp, "importance_pct": round(val / tot * 100.0, 2)}
                for grp, val in raw_imp[sym].items()
            ],
            key=lambda x: -x["importance_pct"],
        )
    return out


def evaluate_and_predict_hourly_24h(base_pipe: Any, db, macro_dates: set[str]) -> dict[str, dict[str, Any]]:
    """Run non-overlapping 30-day (24h window) out-of-sample evaluation + live +24h Chronos-2 forecast."""
    h_frames = []
    for sym in SYMBOLS:
        h_docs = list(
            db["prix_crypto_1h"]
            .find({"symbol": sym}, {"_id": 0, "open_time": 1, "close": 1})
            .sort("open_time", -1)
            .limit(24 * 60)
        )
        if len(h_docs) < 200:
            continue
        h_docs.reverse()
        hdf = pd.DataFrame(h_docs)
        hdf["timestamp"] = pd.to_datetime(hdf["open_time"]).dt.tz_localize(None)
        hdf = hdf.drop_duplicates("timestamp").sort_values("timestamp").set_index("timestamp")
        full_h = pd.date_range(hdf.index.min(), hdf.index.max(), freq="h")
        hdf = hdf.reindex(full_h).ffill().reset_index().rename(columns={"index": "timestamp"})
        hdf["item_id"] = sym
        hdf["close"] = hdf["close"].astype(float)
        hdf["day_of_week"] = hdf["timestamp"].dt.day_of_week.astype(float)
        hdf["is_weekend"] = (hdf["day_of_week"] >= 5).astype(float)
        hdf["is_scheduled_macro_day"] = hdf["timestamp"].dt.strftime("%Y-%m-%d").isin(macro_dates).astype(float)
        h_frames.append(hdf[["item_id", "timestamp", "close", *KNOWN_FUT_COLS]])

    h_panel = pd.concat(h_frames, ignore_index=True)
    max_h = h_panel["timestamp"].max()

    # Non-overlapping 24h evaluation across last 30 days
    maes_m: dict[str, list[float]] = {s: [] for s in SYMBOLS}
    maes_n: dict[str, list[float]] = {s: [] for s in SYMBOLS}
    covs: dict[str, list[float]] = {s: [] for s in SYMBOLS}
    dirs: dict[str, list[int]] = {s: [] for s in SYMBOLS}

    for k in range(30, 0, -1):
        anc = max_h - timedelta(hours=24 * k)
        ctx = h_panel[(h_panel["timestamp"] <= anc) & (h_panel["timestamp"] > anc - timedelta(hours=512))].copy()
        ctx_syms = [s for s in SYMBOLS if len(ctx[ctx["item_id"] == s]) >= 120]
        if not ctx_syms:
            continue
        fut = _future_calendar_df(ctx_syms, anc + timedelta(hours=1), 24, "h", macro_dates)
        pred = base_pipe.predict_df(
            ctx, future_df=fut, prediction_length=24, quantile_levels=[0.1, 0.5, 0.9],
            cross_learning=True, target="close", validate_inputs=True,
        )
        for sym in ctx_syms:
            anc_c = float(ctx[ctx["item_id"] == sym]["close"].iloc[-1])
            act_h = h_panel[(h_panel["item_id"] == sym) & (h_panel["timestamp"] > anc) & (h_panel["timestamp"] <= anc + timedelta(hours=24))].sort_values("timestamp")["close"].to_numpy(dtype=float)
            p_h = pred[pred["item_id"] == sym].sort_values("timestamp")
            if len(act_h) < 24 or len(p_h) < 24:
                continue
            p10 = p_h["0.1"].to_numpy(dtype=float)
            p50 = p_h["0.5"].to_numpy(dtype=float)
            p90 = p_h["0.9"].to_numpy(dtype=float)
            maes_m[sym].append(float(np.mean(np.abs(act_h - p50))))
            maes_n[sym].append(float(np.mean(np.abs(act_h - anc_c))))
            covs[sym].append(float(np.mean((act_h >= p10) & (act_h <= p90))))
            dirs[sym].append(int((act_h[-1] > anc_c) == (p50[-1] > anc_c)))

    # Live +24h prediction
    live_ctx = h_panel[h_panel["timestamp"] > max_h - timedelta(hours=512)].copy()
    live_fut = _future_calendar_df(SYMBOLS, max_h + timedelta(hours=1), 24, "h", macro_dates)
    live_pred = base_pipe.predict_df(
        live_ctx, future_df=live_fut, prediction_length=24, quantile_levels=[0.1, 0.25, 0.5, 0.75, 0.9],
        cross_learning=True, target="close", validate_inputs=True,
    )

    res: dict[str, dict[str, Any]] = {}
    for sym in SYMBOLS:
        s_ctx = live_ctx[live_ctx["item_id"] == sym].tail(72)
        s_pred = live_pred[live_pred["item_id"] == sym].sort_values("timestamp")
        n_w = len(maes_m[sym])
        mm = float(np.mean(maes_m[sym])) if n_w else None
        mn = float(np.mean(maes_n[sym])) if n_w else None
        res[sym] = {
            "latest_date": max_h.strftime("%Y-%m-%d %H:%M"),
            "latest_close": float(s_ctx["close"].iloc[-1]),
            "history_tail": [
                {"timestamp": ts.to_pydatetime().replace(tzinfo=timezone.utc), "actual": round(float(val), 2)}
                for ts, val in zip(s_ctx["timestamp"], s_ctx["close"])
            ],
            "forecast_points": [
                {
                    "timestamp": row["timestamp"].to_pydatetime().replace(tzinfo=timezone.utc),
                    "p10": round(float(row["0.1"]), 2),
                    "p25": round(float(row["0.25"]), 2),
                    "p50": round(float(row["0.5"]), 2),
                    "p75": round(float(row["0.75"]), 2),
                    "p90": round(float(row["0.9"]), 2),
                }
                for _, row in s_pred.iterrows()
            ],
            "track_record": {
                "windows": n_w,
                "mae_model": round(mm, 2) if mm is not None else None,
                "mae_naive": round(mn, 2) if mn is not None else None,
                "mae_skill_pct": round((1.0 - mm / mn) * 100.0, 2) if (mm and mn and mn > 0) else 0.0,
                "p10_p90_coverage": round(float(np.mean(covs[sym])), 4) if n_w else None,
                "dir_hit_rate": round(float(np.mean(dirs[sym])), 4) if n_w else None,
            },
        }
    return res


def main() -> None:
    parser = argparse.ArgumentParser(description="Unified Gold Chronos-2 LoRA covariate forecasting pipeline")
    parser.add_argument("--steps", type=int, default=200, help="LoRA fine-tuning gradient steps per fit")
    args = parser.parse_args()

    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]
    coll = db["forecasts"]
    coll.create_index([("symbol", ASCENDING), ("model", ASCENDING), ("horizon", ASCENDING)], unique=True, name="uniq_forecast_key")

    device = "cuda" if torch.cuda.is_available() else "cpu"
    log.info("Unified AI Engine: %s on %s (%s)", CHRONOS2_MODEL, device, torch.cuda.get_device_name(0) if device == "cuda" else "CPU")

    panel, macro_dates = build_multivariate_panel(db)
    split_ts = pd.Timestamp(SPLIT_DATE)
    train_end_ts = split_ts - timedelta(days=EMBARGO_DAYS)

    base_pipe = BaseChronosPipeline.from_pretrained(CHRONOS2_MODEL, device_map=device, torch_dtype=torch.float32)

    with tempfile.TemporaryDirectory() as tmp_eval, tempfile.TemporaryDirectory() as tmp_prod:
        # 1. Strictly out-of-sample evaluation with 14-day embargo gap
        pre_embargo_df = panel[panel["timestamp"] <= train_end_ts].copy()
        log.info("Fine-tuning Chronos-2 LoRA on pre-embargo training set (<= %s, %d steps)...", train_end_ts.strftime("%Y-%m-%d"), args.steps)
        eval_pipe = _fit_chronos2_lora(base_pipe, pre_embargo_df, num_steps=args.steps, pred_len=14, tmp_dir=tmp_eval)
        eval_14d = evaluate_purged_daily(eval_pipe, panel, macro_dates, train_end_ts, split_ts)

        del eval_pipe
        gc.collect()
        if device == "cuda":
            torch.cuda.empty_cache()

        # 2. Final production LoRA refit on all available history up to latest day
        log.info("Refitting production Chronos-2 LoRA across full history (up to %s, %d steps)...", panel["date"].max(), args.steps)
        base_pipe_prod = BaseChronosPipeline.from_pretrained(CHRONOS2_MODEL, device_map=device, torch_dtype=torch.float32)
        prod_pipe = _fit_chronos2_lora(base_pipe_prod, panel, num_steps=args.steps, pred_len=14, tmp_dir=tmp_prod)

        max_ts = panel["timestamp"].max()
        live_ctx = panel[panel["timestamp"] > max_ts - timedelta(days=260)].copy()
        live_fut = _future_calendar_df(SYMBOLS, max_ts + timedelta(days=1), 14, "D", macro_dates)
        live_pred = _predict_window(prod_pipe, live_ctx, live_fut, 14)
        drivers = compute_driver_attribution(prod_pipe, panel, macro_dates)

        # Hourly 24h evaluation + forecast using zero-shot multivariate base Chronos-2 (hourly resolution)
        hourly_24h = evaluate_and_predict_hourly_24h(base_pipe, db, macro_dates)

    now = datetime.now(timezone.utc)
    gold_docs: list[dict[str, Any]] = []

    for sym in SYMBOLS:
        s_hist = panel[panel["item_id"] == sym].tail(90)
        latest_close = float(s_hist["close"].iloc[-1])
        latest_date = str(s_hist["date"].iloc[-1])

        p_c = live_pred[(live_pred["item_id"] == sym) & (live_pred["target_name"] == "close")].sort_values("timestamp")
        p_v = live_pred[(live_pred["item_id"] == sym) & (live_pred["target_name"] == "vol_z_30d")].sort_values("timestamp")

        fc_points = [
            {
                "timestamp": row["timestamp"].to_pydatetime().replace(tzinfo=timezone.utc),
                "p10": round(float(row["0.1"]), 2),
                "p25": round(float(row["0.25"]), 2),
                "p50": round(float(row["0.5"]), 2),
                "p75": round(float(row["0.75"]), 2),
                "p90": round(float(row["0.9"]), 2),
            }
            for _, row in p_c.iterrows()
        ]
        vol_pts = [
            {
                "timestamp": row["timestamp"].to_pydatetime().replace(tzinfo=timezone.utc),
                "p50": round(float(row["0.5"]), 4),
                "p75": round(float(row["0.75"]), 4),
                "p90": round(float(row["0.9"]), 4),
            }
            for _, row in p_v.iterrows()
        ]

        # Derive plain-English 7d upside bias & turbulence probability from predicted quantile band
        d7 = fc_points[min(6, len(fc_points) - 1)]
        q10, q25, q50, q75, q90 = d7["p10"], d7["p25"], d7["p50"], d7["p75"], d7["p90"]
        if latest_close <= q10:
            up_prob_7d = 0.90
        elif latest_close >= q90:
            up_prob_7d = 0.10
        else:
            xs = [q10, q25, q50, q75, q90]
            probs_below = [0.10, 0.25, 0.50, 0.75, 0.90]
            cdf_cur = float(np.interp(latest_close, xs, probs_below))
            up_prob_7d = round(max(0.05, min(0.95, 1.0 - cdf_cur)), 4)

        peak_vol_7d = max(v["p75"] for v in vol_pts[:7]) if vol_pts else 0.0
        vol_thr = eval_14d[sym]["vol_thresh"]
        turbulence_risk = "High" if peak_vol_7d >= vol_thr else ("Moderate" if peak_vol_7d >= 0.75 * vol_thr else "Low")

        tr = eval_14d[sym]
        log.info(
            "%s 14d Track Record (N=%d windows, 14d embargo): MAE=$%.2f vs Naive=$%.2f (Skill=%+.1f%%) | 80%% Cov=%.1f%% | Dir=%.1f%% (Naive=%.1f%%) | Risk caught=%d/%d (FP=%d)",
            sym, tr["windows"], tr["mae_model"] or 0, tr["mae_naive"] or 0, tr["mae_skill_pct"],
            (tr["p10_p90_coverage"] or 0) * 100, (tr["dir_hit_rate"] or 0) * 100, (tr["naive_dir_rate"] or 0) * 100,
            tr["n_caught"], tr["n_turbulent"], tr["n_false_alarms"],
        )

        gold_docs.append(
            {
                "symbol": sym,
                "model": "chronos2",
                "horizon": "14d",
                "model_id": CHRONOS2_MODEL,
                "device": device,
                "updated_at": now,
                "latest_date": latest_date,
                "latest_close": latest_close,
                "up_prob_7d": round(up_prob_7d, 4),
                "turbulence_risk": turbulence_risk,
                "peak_pred_vol_7d": round(peak_vol_7d, 5),
                "history_tail": [
                    {"timestamp": ts.to_pydatetime().replace(tzinfo=timezone.utc), "actual": round(float(val), 2)}
                    for ts, val in zip(s_hist["timestamp"], s_hist["close"])
                ],
                "forecast_points": fc_points,
                "vol_forecast_points": vol_pts,
                "track_record": {k: v for k, v in tr.items() if k != "eval_trajectory"},
                "eval_trajectory": tr["eval_trajectory"],
                "driver_importance": drivers.get(sym, []),
            }
        )

        h_doc = hourly_24h.get(sym)
        if h_doc:
            gold_docs.append(
                {
                    "symbol": sym,
                    "model": "chronos2",
                    "horizon": "24h",
                    "model_id": CHRONOS2_MODEL,
                    "device": device,
                    "updated_at": now,
                    **h_doc,
                }
            )

    # Replace old multi-model docs cleanly with the unified Chronos-2 Gold forecasts
    coll.delete_many({})
    ops = [
        UpdateOne(
            {"symbol": d["symbol"], "model": d["model"], "horizon": d["horizon"]},
            {"$set": d},
            upsert=True,
        )
        for d in gold_docs
    ]
    if ops:
        coll.bulk_write(ops, ordered=False)

    snap = list(coll.find({}, {"_id": 0}))
    save_gold_json("forecasts_snapshot.json", snap)
    log.info("Stored %d unified Chronos-2 LoRA Gold forecast records in %s.forecasts", len(snap), MONGO_DB)
    client.close()


if __name__ == "__main__":
    main()
