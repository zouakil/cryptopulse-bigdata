"""Gold ML Job: Chronos-Bolt zero-shot fan charts + PyTorch Bi-LSTM (GPU) + LightGBM + SHAP."""
from __future__ import annotations

import argparse
import gc
import logging
import math
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import torch
import torch.nn as nn
import lightgbm as lgb
import shap
from dotenv import load_dotenv
from pymongo import ASCENDING, MongoClient, UpdateOne
from sklearn.metrics import accuracy_score, confusion_matrix, roc_auc_score
from sklearn.preprocessing import StandardScaler
from torch.utils.data import DataLoader, TensorDataset

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.common.hdfs_bronze import save_gold_json  # noqa: E402

load_dotenv()

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "cryptopulse")
SYMBOLS = [s.strip().upper() for s in os.getenv("SYMBOLS", "btcusdt,ethusdt,solusdt").split(",") if s.strip()]
SPLIT_DATE = os.getenv("ML_SPLIT_DATE", "2025-01-01")
SEQ_LEN = 30

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("forecast_job")


class AttentionBiLSTM(nn.Module):
    """Bidirectional LSTM with temporal self-attention for multi-task 7d stress & direction."""

    def __init__(self, n_features: int, hidden: int = 64):
        super().__init__()
        # Avoid cuDNN internal RNN dropout on Windows CUDA (causes 0xC0000409 on process exit); apply nn.Dropout explicitly.
        self.lstm = nn.LSTM(
            input_size=n_features,
            hidden_size=hidden,
            num_layers=2,
            batch_first=True,
            dropout=0.0,
            bidirectional=True,
        )
        self.lstm_drop = nn.Dropout(0.2)
        self.attn = nn.Linear(hidden * 2, 1)
        self.head = nn.Sequential(
            nn.Linear(hidden * 2, 64),
            nn.ReLU(),
            nn.Dropout(0.2),
            nn.Linear(64, 2),
        )

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        seq_out, _ = self.lstm(x)                      # (B, T, 2H)
        seq_out = self.lstm_drop(seq_out)
        weights = torch.softmax(self.attn(seq_out), dim=1)
        context = torch.sum(seq_out * weights, dim=1)  # (B, 2H)
        return self.head(context)


def compute_rsi(series: pd.Series, period: int = 14) -> pd.Series:
    delta = series.diff()
    gain = delta.clip(lower=0.0).rolling(period).mean()
    loss = (-delta.clip(upper=0.0)).rolling(period).mean()
    rs = gain / loss.replace(0.0, np.nan)
    return 100.0 - (100.0 / (1.0 + rs))


def build_feature_frame(db, symbol: str) -> pd.DataFrame:
    """Assemble daily Binance + FRED + GDELT ML feature table for one symbol."""
    reg_docs = list(db["market_regimes"].find({"symbol": symbol}, {"_id": 0}).sort("date", ASCENDING))
    if not reg_docs:
        return pd.DataFrame()
    df = pd.DataFrame(reg_docs)
    df["date_dt"] = pd.to_datetime(df["date"])
    df = df.sort_values("date_dt").reset_index(drop=True)

    df["ret_1d"] = df["ret"].fillna(0.0)
    df["ret_3d"] = df["close"].pct_change(3).fillna(0.0)
    df["ret_7d"] = df["ret_7d"].fillna(0.0)
    df["ret_30d"] = df["ret_30d"].fillna(0.0)
    df["rsi_14"] = compute_rsi(df["close"]).fillna(50.0)
    df["close_to_sma50"] = ((df["close"] / df["sma_50"]) - 1.0).fillna(0.0)
    df["mayer_multiple"] = df["mayer_multiple"].fillna(1.0)
    df["price_pct_365d"] = df["price_pct_365d"].fillna(50.0)
    df["drawdown_ath_pct"] = df["drawdown_ath_pct"].fillna(0.0)
    df["range_pct"] = ((df["high"] - df["low"]) / df["open"].replace(0.0, np.nan)).fillna(0.0)
    df["dff_val"] = df["DFF"].ffill().bfill().fillna(0.0)
    df["dff_chg_30d"] = df["dff_val"].diff(30).fillna(0.0)
    df["t10y2y_val"] = df["T10Y2Y"].ffill().bfill().fillna(0.0)
    df["cpi_val"] = df["CPIAUCSL"].ffill().bfill().fillna(0.0)
    df["cpi_chg_30d"] = df["cpi_val"].pct_change(30).fillna(0.0)
    df["vix_val"] = df["VIXCLS"].ffill().bfill().fillna(20.0) if "VIXCLS" in df.columns else 20.0
    df["dxy_val"] = df["DTWEXBGS"].ffill().bfill().fillna(100.0) if "DTWEXBGS" in df.columns else 100.0
    df["hy_spread_val"] = df["BAMLH0A0HYM2"].ffill().bfill().fillna(4.0) if "BAMLH0A0HYM2" in df.columns else 4.0
    df["dgs10_val"] = df["DGS10"].ffill().bfill().fillna(3.5) if "DGS10" in df.columns else 3.5
    walcl_s = df["WALCL"].ffill().bfill() if "WALCL" in df.columns else pd.Series(1.0, index=df.index)
    df["walcl_chg_30d"] = walcl_s.pct_change(30).replace([np.inf, -np.inf], np.nan).fillna(0.0)
    df["is_macro_flag"] = df["is_macro_day"].astype(float)

    # Daily aggregated GDELT news tone/count for both crypto and macro groups
    news_docs = list(
        db["news_timeline"].find(
            {},
            {"_id": 0, "query_group": 1, "timestamp": 1, "article_count": 1, "avg_tone": 1},
        )
    )
    if news_docs:
        ndf = pd.DataFrame(news_docs)
        ndf["date"] = pd.to_datetime(ndf["timestamp"], utc=True).dt.strftime("%Y-%m-%d")
        c_df = (
            ndf[ndf["query_group"] == "crypto_reaction"]
            .groupby("date", as_index=False)
            .agg(news_articles=("article_count", "sum"), news_tone=("avg_tone", "mean"))
        )
        m_df = (
            ndf[ndf["query_group"] == "macro_anticipation"]
            .groupby("date", as_index=False)
            .agg(macro_news_tone=("avg_tone", "mean"))
        )
        df = df.merge(c_df, on="date", how="left").merge(m_df, on="date", how="left")
    else:
        df["news_articles"] = np.nan
        df["news_tone"] = np.nan
        df["macro_news_tone"] = np.nan
    df["news_articles"] = df["news_articles"].fillna(0.0)
    df["news_tone"] = df["news_tone"].fillna(0.0)
    df["macro_news_tone"] = df["macro_news_tone"].fillna(0.0)

    # Targets: next-7d stress regime & next-7d positive return
    is_stress_day = df["market_health"].isin(["High Stress", "Panic / Capitulation"]).astype(int)
    # Forward 7-day rolling max of stress flag (looking strictly ahead t+1..t+7)
    fwd_stress = (
        is_stress_day.shift(-1)
        .rolling(window=7, min_periods=1)
        .max()
        .shift(-6)
    )
    df["target_stress_7d"] = fwd_stress
    df["target_up_7d"] = np.where(df["fwd_ret_7d"].notna(), (df["fwd_ret_7d"] > 0).astype(float), np.nan)
    return df


FEATURE_COLS = [
    "ret_1d", "ret_3d", "ret_7d", "ret_30d",
    "realized_vol", "vol_z_30d", "volume_z_30d", "range_pct",
    "rsi_14", "close_to_sma50", "mayer_multiple", "price_pct_365d", "drawdown_ath_pct",
    "dff_val", "dff_chg_30d", "t10y2y_val", "cpi_chg_30d", "is_macro_flag",
    "vix_val", "dxy_val", "hy_spread_val", "dgs10_val", "walcl_chg_30d",
    "news_articles", "news_tone", "macro_news_tone",
]


def safe_auc(y_true: np.ndarray, y_prob: np.ndarray) -> float | None:
    if len(np.unique(y_true)) < 2:
        return None
    return round(float(roc_auc_score(y_true, y_prob)), 4)


def conf_dict(y_true: np.ndarray, y_prob: np.ndarray, thresh: float = 0.5) -> dict[str, int]:
    """Return 2x2 confusion matrix counts (tn, fp, fn, tp) against real outcomes."""
    tn, fp, fn, tp = confusion_matrix(y_true, (y_prob >= thresh).astype(int), labels=[0, 1]).ravel()
    return {"tn": int(tn), "fp": int(fp), "fn": int(fn), "tp": int(tp)}


def train_and_evaluate_tabular_and_lstm(df: pd.DataFrame, device: str) -> dict[str, Any]:
    """Walk-forward evaluation (< SPLIT_DATE train, >= SPLIT_DATE test) for LightGBM + Bi-LSTM."""
    labeled = df.dropna(subset=["target_stress_7d", "target_up_7d"]).reset_index(drop=True)
    train_mask = labeled["date"] < SPLIT_DATE
    test_mask = labeled["date"] >= SPLIT_DATE
    if train_mask.sum() < 200 or test_mask.sum() < 30:
        return {"error": "insufficient rows for walk-forward split"}

    X_train = labeled.loc[train_mask, FEATURE_COLS].to_numpy(dtype=np.float32)
    X_test = labeled.loc[test_mask, FEATURE_COLS].to_numpy(dtype=np.float32)
    y_stress_train = labeled.loc[train_mask, "target_stress_7d"].to_numpy(dtype=np.int64)
    y_stress_test = labeled.loc[test_mask, "target_stress_7d"].to_numpy(dtype=np.int64)
    y_up_train = labeled.loc[train_mask, "target_up_7d"].to_numpy(dtype=np.int64)
    y_up_test = labeled.loc[test_mask, "target_up_7d"].to_numpy(dtype=np.int64)

    # Latest feature row for live inference
    X_latest = df[FEATURE_COLS].iloc[-1:].to_numpy(dtype=np.float32)

    # ---- 1. LightGBM + SHAP ----
    lgb_stress = lgb.LGBMClassifier(
        n_estimators=200, learning_rate=0.04, num_leaves=15, subsample_for_bin=2000,
        random_state=42, verbose=-1,
    )
    lgb_stress.fit(X_train, y_stress_train)
    p_stress_lgb = lgb_stress.predict_proba(X_test)[:, 1]
    latest_stress_lgb = float(lgb_stress.predict_proba(X_latest)[0, 1])

    lgb_up = lgb.LGBMClassifier(
        n_estimators=200, learning_rate=0.04, num_leaves=15, subsample_for_bin=2000,
        random_state=42, verbose=-1,
    )
    lgb_up.fit(X_train, y_up_train)
    p_up_lgb = lgb_up.predict_proba(X_test)[:, 1]
    latest_up_lgb = float(lgb_up.predict_proba(X_latest)[0, 1])

    # SHAP feature importance for stress model
    explainer = shap.TreeExplainer(lgb_stress)
    shap_vals = explainer.shap_values(X_test)
    if isinstance(shap_vals, list):
        shap_vals = shap_vals[1]
    mean_abs_shap = np.abs(shap_vals).mean(axis=0)
    total_shap = float(mean_abs_shap.sum()) or 1.0
    shap_top = sorted(
        [
            {"feature": col, "importance_pct": round(float(val) / total_shap * 100.0, 2)}
            for col, val in zip(FEATURE_COLS, mean_abs_shap)
        ],
        key=lambda x: -x["importance_pct"],
    )[:10]

    # ---- 2. PyTorch Bi-LSTM + Attention ----
    scaler = StandardScaler()
    scaler.fit(X_train)
    X_all_scaled = scaler.transform(df[FEATURE_COLS].to_numpy(dtype=np.float32))
    X_lab_scaled = scaler.transform(labeled[FEATURE_COLS].to_numpy(dtype=np.float32))

    seq_X, seq_y, seq_dates = [], [], []
    for i in range(SEQ_LEN - 1, len(labeled)):
        seq_X.append(X_lab_scaled[i - SEQ_LEN + 1 : i + 1])
        seq_y.append([labeled.loc[i, "target_stress_7d"], labeled.loc[i, "target_up_7d"]])
        seq_dates.append(labeled.loc[i, "date"])
    seq_X_arr = np.asarray(seq_X, dtype=np.float32)
    seq_y_arr = np.asarray(seq_y, dtype=np.float32)
    seq_dates_arr = np.asarray(seq_dates)

    tr_idx = seq_dates_arr < SPLIT_DATE
    te_idx = seq_dates_arr >= SPLIT_DATE

    torch.manual_seed(42)
    model = AttentionBiLSTM(len(FEATURE_COLS), hidden=64).to(device)
    optimizer = torch.optim.AdamW(model.parameters(), lr=1e-3, weight_decay=1e-4)
    criterion = nn.BCEWithLogitsLoss()

    ds = TensorDataset(torch.from_numpy(seq_X_arr[tr_idx]), torch.from_numpy(seq_y_arr[tr_idx]))
    loader = DataLoader(ds, batch_size=64, shuffle=True)

    model.train()
    for _ in range(18):
        for bx, by in loader:
            bx, by = bx.to(device), by.to(device)
            optimizer.zero_grad()
            loss = criterion(model(bx), by)
            loss.backward()
            optimizer.step()

    model.eval()
    with torch.no_grad():
        logits_test = model(torch.from_numpy(seq_X_arr[te_idx]).to(device))
        probs_test = torch.sigmoid(logits_test).cpu().numpy()
        seq_latest = torch.from_numpy(X_all_scaled[-SEQ_LEN:][None, ...]).to(device)
        probs_latest = torch.sigmoid(model(seq_latest)).cpu().numpy()[0]

    p_stress_lstm = probs_test[:, 0]
    p_up_lstm = probs_test[:, 1]
    y_te_stress = seq_y_arr[te_idx, 0].astype(int)
    y_te_up = seq_y_arr[te_idx, 1].astype(int)

    # Naive persistence baseline: yesterday's stress / 50% coin-flip direction
    naive_stress_acc = float(accuracy_score(y_stress_test, labeled.loc[test_mask, "market_health"].isin(["High Stress", "Panic / Capitulation"]).to_numpy(dtype=int)))
    majority_up = int(y_up_train.mean() >= 0.5)
    naive_up_acc = float(accuracy_score(y_up_test, np.full_like(y_up_test, majority_up)))

    return {
        "split_date": SPLIT_DATE,
        "train_days": int(train_mask.sum()),
        "test_days": int(test_mask.sum()),
        "latest_date": str(df["date"].iloc[-1]),
        "latest_close": float(df["close"].iloc[-1]),
        "lightgbm": {
            "latest_prob_stress_7d": round(latest_stress_lgb, 4),
            "latest_prob_up_7d": round(latest_up_lgb, 4),
            "test_stress_auc": safe_auc(y_stress_test, p_stress_lgb),
            "test_stress_acc": round(float(accuracy_score(y_stress_test, p_stress_lgb >= 0.5)), 4),
            "stress_cm": conf_dict(y_stress_test, p_stress_lgb),
            "test_up_auc": safe_auc(y_up_test, p_up_lgb),
            "test_up_acc": round(float(accuracy_score(y_up_test, p_up_lgb >= 0.5)), 4),
            "up_cm": conf_dict(y_up_test, p_up_lgb),
            "shap_top_features": shap_top,
        },
        "bilstm_gpu": {
            "device": device,
            "latest_prob_stress_7d": round(float(probs_latest[0]), 4),
            "latest_prob_up_7d": round(float(probs_latest[1]), 4),
            "test_stress_auc": safe_auc(y_te_stress, p_stress_lstm),
            "test_stress_acc": round(float(accuracy_score(y_te_stress, p_stress_lstm >= 0.5)), 4),
            "stress_cm": conf_dict(y_te_stress, p_stress_lstm),
            "test_up_auc": safe_auc(y_te_up, p_up_lstm),
            "test_up_acc": round(float(accuracy_score(y_te_up, p_up_lstm >= 0.5)), 4),
            "up_cm": conf_dict(y_te_up, p_up_lstm),
        },
        "naive_baseline": {
            "test_stress_acc": round(naive_stress_acc, 4),
            "test_up_acc": round(naive_up_acc, 4),
        },
    }


def run_chronos_forecast(
    pipeline: Any,
    series: np.ndarray,
    timestamps: list[datetime],
    step_delta: timedelta,
    pred_len: int,
) -> dict[str, Any]:
    """Run zero-shot Chronos-Bolt quantile forecast + rolling backtest MAE vs naive persistence."""
    ctx = torch.tensor(series[-512:], dtype=torch.float32)
    q_tensor, mean_tensor = pipeline.predict_quantiles(
        inputs=ctx,
        prediction_length=pred_len,
        quantile_levels=[0.1, 0.5, 0.9],
    )
    q = q_tensor[0].cpu().numpy()  # (pred_len, 3)

    last_ts = timestamps[-1]
    points = []
    for i in range(pred_len):
        t = last_ts + step_delta * (i + 1)
        points.append(
            {
                "timestamp": t,
                "p10": round(float(q[i, 0]), 4),
                "p50": round(float(q[i, 1]), 4),
                "p90": round(float(q[i, 2]), 4),
            }
        )

    # Out-of-sample rolling backtest on last 4 non-overlapping windows
    maes_model, maes_naive, covs, dir_hits = [], [], [], []
    for k in range(1, 5):
        end_idx = len(series) - k * pred_len
        if end_idx < 100:
            break
        hist = torch.tensor(series[max(0, end_idx - 512) : end_idx], dtype=torch.float32)
        actual = series[end_idx : end_idx + pred_len]
        qt, _ = pipeline.predict_quantiles(inputs=hist, prediction_length=pred_len, quantile_levels=[0.1, 0.5, 0.9])
        q_arr = qt[0].cpu().numpy()
        maes_model.append(float(np.mean(np.abs(actual - q_arr[:, 1]))))
        maes_naive.append(float(np.mean(np.abs(actual - series[end_idx - 1]))))
        covs.append(float(np.mean((actual >= q_arr[:, 0]) & (actual <= q_arr[:, 2]))))
        dir_hits.append(float((actual[-1] >= series[end_idx - 1]) == (q_arr[-1, 1] >= series[end_idx - 1])))

    return {
        "history_tail": [
            {"timestamp": ts, "actual": round(float(val), 4)}
            for ts, val in zip(timestamps[-60:], series[-60:])
        ],
        "forecast_points": points,
        "backtest": {
            "windows": len(maes_model),
            "mae_chronos": round(float(np.mean(maes_model)), 4) if maes_model else None,
            "mae_naive": round(float(np.mean(maes_naive)), 4) if maes_naive else None,
            "p10_p90_coverage": round(float(np.mean(covs)), 4) if covs else None,
            "dir_hit_rate": round(float(np.mean(dir_hits)), 4) if dir_hits else None,
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Gold ML & Chronos-Bolt forecasting pipeline")
    parser.add_argument("--stage", choices=["all", "chronos", "ensemble"], default="all")
    args = parser.parse_args()

    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]
    coll = db["forecasts"]
    coll.create_index([("symbol", ASCENDING), ("model", ASCENDING), ("horizon", ASCENDING)], unique=True, name="uniq_forecast_key")

    if args.stage == "all":
        script_path = str(Path(__file__).resolve())
        subprocess.run([sys.executable, script_path, "--stage", "chronos"], check=True)
        subprocess.run([sys.executable, script_path, "--stage", "ensemble"], check=True)
        snap = list(coll.find({}, {"_id": 0}))
        save_gold_json("forecasts_snapshot.json", snap)
        log.info("Stored %d Gold forecast records in %s.forecasts", len(snap), MONGO_DB)
        client.close()
        return

    device = "cuda" if torch.cuda.is_available() else "cpu"
    log.info("Running forecast_job stage=%s on device=%s (%s)", args.stage, device, torch.cuda.get_device_name(0) if device == "cuda" else "CPU")

    chronos_pipe = None
    if args.stage == "chronos":
        from chronos import BaseChronosPipeline

        log.info("Loading amazon/chronos-bolt-small on %s ...", device)
        chronos_pipe = BaseChronosPipeline.from_pretrained(
            "amazon/chronos-bolt-small",
            device_map=device,
            torch_dtype=torch.float32,
        )

    now = datetime.now(timezone.utc)
    all_gold_docs: list[dict[str, Any]] = []

    for symbol in SYMBOLS:
        df = build_feature_frame(db, symbol)
        if df.empty:
            log.warning("Skipping %s: no market_regimes rows", symbol)
            continue

        if args.stage == "ensemble":
            # 1. LightGBM + PyTorch Bi-LSTM (7d Stress + Direction)
            ml_res = train_and_evaluate_tabular_and_lstm(df, device)
            ml_doc = {"symbol": symbol, "model": "ensemble_ml", "horizon": "7d", "updated_at": now, **ml_res}
            all_gold_docs.append(ml_doc)
            log.info(
                "%s ensemble complete | LGB stress_prob=%.2f (AUC=%s) | BiLSTM stress_prob=%.2f (AUC=%s)",
                symbol,
                ml_res.get("lightgbm", {}).get("latest_prob_stress_7d", -1),
                ml_res.get("lightgbm", {}).get("test_stress_auc"),
                ml_res.get("bilstm_gpu", {}).get("latest_prob_stress_7d", -1),
                ml_res.get("bilstm_gpu", {}).get("test_stress_auc"),
            )
            continue

        # 2. Chronos-Bolt Daily Price +14d
        d_ts = [t.to_pydatetime().replace(tzinfo=timezone.utc) for t in pd.to_datetime(df["date"])]
        c_daily_price = run_chronos_forecast(
            chronos_pipe, df["close"].to_numpy(dtype=np.float32), d_ts, timedelta(days=1), pred_len=14
        )
        all_gold_docs.append({"symbol": symbol, "model": "chronos_bolt_price", "horizon": "14d", "updated_at": now, **c_daily_price})

        # 3. Chronos-Bolt Daily Realized Volatility +14d
        c_daily_vol = run_chronos_forecast(
            chronos_pipe, df["realized_vol"].to_numpy(dtype=np.float32), d_ts, timedelta(days=1), pred_len=14
        )
        all_gold_docs.append({"symbol": symbol, "model": "chronos_bolt_vol", "horizon": "14d", "updated_at": now, **c_daily_vol})

        # 4. Chronos-Bolt Hourly Price +24h (from prix_crypto_1h)
        h_docs = list(
            db["prix_crypto_1h"]
            .find({"symbol": symbol}, {"_id": 0, "open_time": 1, "close": 1})
            .sort("open_time", -1)
            .limit(720)
        )
        if len(h_docs) >= 120:
            h_docs.reverse()
            h_ts = [
                d["open_time"].replace(tzinfo=timezone.utc) if d["open_time"].tzinfo is None else d["open_time"]
                for d in h_docs
            ]
            h_vals = np.array([d["close"] for d in h_docs], dtype=np.float32)
            c_hourly = run_chronos_forecast(chronos_pipe, h_vals, h_ts, timedelta(hours=1), pred_len=24)
            all_gold_docs.append({"symbol": symbol, "model": "chronos_bolt_price", "horizon": "24h", "updated_at": now, **c_hourly})
        log.info("%s chronos complete", symbol)

    ops = [
        UpdateOne(
            {"symbol": d["symbol"], "model": d["model"], "horizon": d["horizon"]},
            {"$set": d},
            upsert=True,
        )
        for d in all_gold_docs
    ]
    if ops:
        coll.bulk_write(ops, ordered=False)
    log.info("Stage %s upserted %d records in %s.forecasts", args.stage, len(all_gold_docs), MONGO_DB)

    client.close()
    del chronos_pipe
    gc.collect()
    if device == "cuda":
        torch.cuda.synchronize()
        torch.cuda.empty_cache()


if __name__ == "__main__":
    main()
