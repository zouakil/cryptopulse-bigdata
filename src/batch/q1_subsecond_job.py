"""1-second resolution macro announcement micro-study (Q1: BTC vs ETH vs SOL reaction timing)."""
from __future__ import annotations

import logging
import math
import os
import sys
import threading
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import requests
from dotenv import load_dotenv
from pymongo import ASCENDING, MongoClient

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.common.hdfs_bronze import load_cached_json, save_bronze_json, save_gold_json  # noqa: E402

load_dotenv()

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "cryptopulse")
SYMBOLS = [s.strip().upper() for s in os.getenv("SYMBOLS", "btcusdt,ethusdt,solusdt").split(",") if s.strip()]
BINANCE_KLINES_URL = "https://api.binance.com/api/v3/klines"
CACHE_NS = "binance_1s"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("q1_subsecond_job")
_thread_local = threading.local()


def _session() -> requests.Session:
    s = getattr(_thread_local, "sess", None)
    if s is None:
        s = requests.Session()
        adapter = requests.adapters.HTTPAdapter(pool_connections=16, pool_maxsize=16)
        s.mount("http://", adapter)
        s.mount("https://", adapter)
        _thread_local.sess = s
    return s


def _fetch_event_1s(symbol: str, event_key: str, t0_ts: int) -> dict[str, Any] | None:
    """Fetch [-60s, +180s] 1s klines around t0_ts from Binance API or local Bronze cache."""
    rel_path = f"{CACHE_NS}/{event_key}_{symbol}.json"
    cached = load_cached_json(rel_path)
    if cached is not None:
        return cached

    start_ms = (t0_ts - 60) * 1000
    end_ms = (t0_ts + 180) * 1000
    try:
        resp = _session().get(
            BINANCE_KLINES_URL,
            params={"symbol": symbol, "interval": "1s", "startTime": start_ms, "endTime": end_ms, "limit": 300},
            timeout=15,
        )
        if resp.status_code != 200:
            return None
        raw = resp.json()
        if not raw or len(raw) < 100:
            return None
        bars = [
            {
                "s": int(r[0] // 1000) - t0_ts,
                "c": float(r[4]),
                "qv": float(r[7]),
            }
            for r in raw
        ]
        payload = {"symbol": symbol, "event_key": event_key, "t0_ts": t0_ts, "bars": bars}
        save_bronze_json(rel_path, payload, upload_hdfs=False)
        return payload
    except requests.RequestException:
        return None


def _pearson(xs: list[float], ys: list[float]) -> float | None:
    if len(xs) < 10:
        return None
    x_arr = np.asarray(xs, dtype=np.float64)
    y_arr = np.asarray(ys, dtype=np.float64)
    x_c = x_arr - x_arr.mean()
    y_c = y_arr - y_arr.mean()
    denom = math.sqrt(float((x_c ** 2).sum() * (y_c ** 2).sum()))
    if denom < 1e-15:
        return None
    return float((x_c * y_c).sum() / denom)


def main() -> None:
    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]

    # Binance 1s klines cover mid-2022 onward reliably; filter recent years of major US macro shocks
    events = list(
        db["macro_events"].find(
            {"event_date": {"$gte": "2022-08-01"}},
            {"_id": 0, "event_type": 1, "event_date": 1, "t0_utc": 1},
        )
    )
    log.info("Analyzing %d US macro releases (>= 2022-08-01) at 1-second resolution", len(events))

    tasks = []
    event_meta: dict[str, tuple[str, str, int]] = {}
    for ev in events:
        t0 = ev["t0_utc"]
        if t0.tzinfo is None:
            t0 = t0.replace(tzinfo=timezone.utc)
        t0_ts = int(t0.timestamp())
        ek = f"{ev['event_type']}_{ev['event_date']}"
        event_meta[ek] = (ev["event_type"], ev["event_date"], t0_ts)
        for sym in SYMBOLS:
            tasks.append((sym, ek, t0_ts))

    fetched: dict[tuple[str, str], dict[int, tuple[float, float]]] = {}
    with ThreadPoolExecutor(max_workers=10) as pool:
        futs = {pool.submit(_fetch_event_1s, sym, ek, t0_ts): (sym, ek) for sym, ek, t0_ts in tasks}
        for fut in as_completed(futs):
            res = fut.result()
            if not res:
                continue
            bars = sorted(res["bars"], key=lambda b: b["s"])
            sec_map: dict[int, tuple[float, float]] = {}
            for idx in range(1, len(bars)):
                prev_c = bars[idx - 1]["c"]
                cur_c = bars[idx]["c"]
                s = bars[idx]["s"]
                if prev_c > 0 and bars[idx]["s"] - bars[idx - 1]["s"] == 1:
                    ret_1s = (cur_c - prev_c) / prev_c
                    sec_map[s] = (ret_1s, bars[idx]["qv"])
            if len(sec_map) >= 120:
                fetched[(res["event_key"], res["symbol"])] = sec_map

    log.info("Loaded 1s windows for %d event-symbol pairs", len(fetched))

    now = datetime.now(timezone.utc)
    docs: list[dict[str, Any]] = []
    curve_bins: dict[tuple[str, int], list[tuple[float, float, float]]] = defaultdict(list)
    xcorr_pairs: dict[tuple[str, int], tuple[list[float], list[float]]] = defaultdict(lambda: ([], []))

    for ek, (etype, edate, _) in event_meta.items():
        # Per-symbol baseline & first-jump second
        ev_series: dict[str, dict[int, tuple[float, float, float]]] = {}
        for sym in SYMBOLS:
            sec_map = fetched.get((ek, sym))
            if not sec_map:
                continue
            pre_abs = [abs(v[0]) for s, v in sec_map.items() if -59 <= s <= -10]
            pre_qv = [v[1] for s, v in sec_map.items() if -59 <= s <= -10]
            if len(pre_abs) < 25:
                continue
            base_abs = max(float(np.median(pre_abs)), 1e-6)
            base_qv = max(float(np.median(pre_qv)), 1.0)

            norm_map = {s: (r, abs(r) / base_abs, qv / base_qv) for s, (r, qv) in sec_map.items()}
            ev_series[sym] = norm_map

            post = [(s, norm_map[s]) for s in sorted(norm_map) if 0 <= s <= 60]
            if len(post) < 30:
                continue
            t_first_jump = next((s for s, (r, av, _) in post if av >= 4.0 and abs(r) >= 0.00015), None)
            t_first_qv = next((s for s, (_, _, qvr) in post if qvr >= 5.0), None)
            max_1s_bps = max(abs(p[1][0]) for p in post if 0 <= p[0] <= 15) * 10000.0
            ret_5s_pct = sum(p[1][0] for p in post if 0 <= p[0] < 5) * 100.0

            docs.append(
                {
                    "study_type": "q1_1s_lag",
                    "key": f"{ek}|{sym}",
                    "event_key": ek,
                    "event_type": etype,
                    "event_date": edate,
                    "symbol": sym,
                    "t_first_jump_sec": t_first_jump,
                    "t_first_qv_sec": t_first_qv,
                    "max_1s_bps_15s": round(max_1s_bps, 2),
                    "ret_5s_pct": round(ret_5s_pct, 4),
                    "updated_at": now,
                }
            )
            for s, (r, av, qvr) in norm_map.items():
                if -15 <= s <= 60:
                    curve_bins[(sym, s)].append((abs(r) * 10000.0, av, qvr))

        # BTC vs follower 1s cross-correlation around shock [-5s .. +60s]
        btc = ev_series.get("BTCUSDT")
        if not btc:
            continue
        for follower in SYMBOLS:
            if follower == "BTCUSDT" or follower not in ev_series:
                continue
            fmap = ev_series[follower]
            for lag_sec in range(-10, 11):
                xs, ys = xcorr_pairs[(follower, lag_sec)]
                for s in range(-5, 61):
                    s_f = s + lag_sec
                    if s in btc and s_f in fmap:
                        xs.append(btc[s][0])
                        ys.append(fmap[s_f][0])

    for (sym, s), pts in sorted(curve_bins.items()):
        docs.append(
            {
                "study_type": "q1_1s_curve",
                "key": f"{sym}|{s}",
                "symbol": sym,
                "rel_sec": s,
                "n_events": len(pts),
                "mean_abs_ret_bps": round(sum(p[0] for p in pts) / len(pts), 3),
                "mean_abn_vol_1s": round(sum(p[1] for p in pts) / len(pts), 3),
                "mean_abn_qv_1s": round(sum(p[2] for p in pts) / len(pts), 3),
                "updated_at": now,
            }
        )

    for (follower, lag_sec), (xs, ys) in sorted(xcorr_pairs.items()):
        corr = _pearson(xs, ys)
        docs.append(
            {
                "study_type": "q1_1s_xcorr",
                "key": f"{follower}|{lag_sec}",
                "leader": "BTCUSDT",
                "follower": follower,
                "lag_sec": lag_sec,
                "n_pairs": len(xs),
                "ret_corr": round(corr, 4) if corr is not None else None,
                "updated_at": now,
            }
        )

    coll = db["event_studies_1s"]
    coll.create_index([("study_type", ASCENDING), ("key", ASCENDING)], unique=True, name="uniq_q1_1s")
    coll.delete_many({})
    if docs:
        coll.insert_many(docs, ordered=False)
    save_gold_json("q1_subsecond.json", [{k: v for k, v in d.items() if k != "updated_at"} for d in docs])
    log.info("Stored %d 1-second Q1 micro-study records in %s.event_studies_1s", len(docs), MONGO_DB)
    client.close()


if __name__ == "__main__":
    main()
