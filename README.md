# CryptoPulse

End-to-end **Big Data & Applied AI** platform analyzing **Bitcoin (`BTCUSDT`)**, **Ethereum (`ETHUSDT`)**, and **Solana (`SOLUSDT`)** alongside US macroeconomic announcements (**FRED** & **Federal Reserve FOMC**) and global news sentiment (**GDELT 2.0** + **FinBERT GPU**).

Designed around a **Medallion Lakehouse** architecture (`Bronze → Silver → Gold`) combining **Apache Kafka**, **Apache Spark** (Structured Streaming + Batch), **Hadoop HDFS** (Parquet), **MongoDB**, **Apache Airflow**, GPU NLP/forecasting (**FinBERT** & **Chronos-2 LoRA**), and **Streamlit**.

---

## Core Questions Investigated

1. **Macroeconomic Shock Impact (`Q3`)** — How strongly do US releases (`CPI`, `FOMC`, `NFP`, `PCE`, `PPI`) affect trading volume and volatility at `t = 0` relative to normal days?
2. **Sub-Second Lead/Lag (`Q1`)** — Across `BTCUSDT`, `ETHUSDT`, and `SOLUSDT`, does one asset react first after US announcements? Measured down to **1-second resolution** via Binance REST `/api/v3/klines?interval=1s`.
3. **Press vs. Price Timing (`Q2`)** — Does financial media anticipate market swings or react after price shocks? Measured via GDELT 15-minute cross-correlation and **FinBERT** tone scoring.
4. **Leakage-Free AI Forecasting** — How reliable is multivariate **Amazon Chronos-2 (LoRA)** when strictly evaluated out-of-sample with publication-lagged FRED macro indicators and a **14-day embargo**?

---

## Architecture Overview

```text
  Sources                 Ingestion (Host -> Kafka)          Processing & AI                     Storage & UI
  ───────                 ─────────────────────────          ───────────────                     ────────────
  Binance WS (1m) ──┐
  Binance CSV/REST ─┼──▶ binance_producer / catch_up ──▶ Kafka `price` (3p) ──▶ Spark Streaming (consumer_price)
                    │                                                                    │
  FRED API (18 ser.)┼──▶ fred_producer (3600s) ────────▶ Kafka `annonces` (1p) ──────────┼──▶ MongoDB (:27017) ──▶ Streamlit (:8501)
  Fed FOMC HTML ────┘                                                                    │           ▲
                                                                                         ▼           │
  GDELT 2.0 GKG ───────▶ gdelt_producer (900s) + GPU FinBERT ──▶ Kafka `news` (1p)    HDFS (:9870) ──┤
                                                                                    Bronze/Silver/Gold
                                                                                         │           ▲
                                                        6 Spark Batch Jobs + Chronos-2 LoRA (GPU) ───┘
```

### Hybrid Runtime Split
- **Docker Compose Cluster** (`docker-compose.yml`): `zookeeper`, `kafka`, `kafka-ui`, `mongodb`, `namenode`, `datanode`, `consumer-price` (Spark 3.5.3 Structured Streaming), 6 on-demand `batch-*` Spark jobs (`--profile batch`), and optional `airflow` UI/scheduler (`--profile airflow`).
- **Host Python Runtime** (`.venv`): live Kafka producers (`binance`, `fred`, `gdelt`), smart catch-up & sync planner (`smart_sync.py`), GPU ML workloads (`ProsusAI/finbert` and `amazon/chronos-2` via CUDA), 1-second micro-study (`q1_subsecond_job.py`), and the **Streamlit** dashboard.

---

## Repository Structure

```text
├── .env.example                     # Environment template (FRED API key, Kafka, MongoDB, symbols)
├── .gitignore                       # Ignores secrets, venvs, local data/logs, caches & slide assets
├── .streamlit/config.toml           # Streamlit dark theme configuration
├── docker-compose.yml               # Kafka, ZooKeeper, MongoDB, HDFS, Spark Streaming/Batch & Airflow
├── hadoop.env                       # Hadoop HDFS configuration (namenode/datanode XML properties)
├── requirements.txt                 # Host Python dependencies (Kafka, MongoDB, PyTorch, Chronos-2, Streamlit)
├── airflow/
│   └── dags/cryptopulse_dag.py      # Airflow DAG `cryptopulse_medallion_pipeline` (every 6h)
├── docker/
│   └── spark/Dockerfile             # Custom Spark 3.5.3 image with PyMongo & checkpoint directories
├── scripts/
│   └── start.ps1                    # One-command Windows startup, downtime catch-up, Spark & UI launcher
└── src/
    ├── batch/                       # Spark Batch jobs (HDFS Parquet Silver/Gold) + 1s Binance study
    │   ├── archive_job.py           # MongoDB `prix_crypto` -> HDFS `/cryptopulse/silver/klines_1m` Parquet
    │   ├── baseline_job.py          # Hourly median & MAD baseline (`baseline_zscore`)
    │   ├── metrics_job.py           # Batch backfill for `live_metrics` z-score alerts
    │   ├── silver_resample_job.py   # 1m -> 1h/1d OHLCV resampling & macro/news HDFS Silver sync
    │   ├── regime_job.py            # Daily Bull/Bear regime, Market Health & Valuation Odds (`gold`)
    │   ├── event_study_job.py       # Macro reaction (Q3), asset lag (Q1) & press lead/lag (Q2)
    │   └── q1_subsecond_job.py      # 1-second Binance shock window around FOMC/US macro releases
    ├── common/
    │   └── hdfs_bronze.py           # Bronze/Gold JSON persistence (`data/bronze`, `data/gold`, HDFS)
    ├── consumers/
    │   └── consumer_price.py        # Spark Streaming: Kafka `price` -> MongoDB `prix_crypto` & `live_metrics`
    ├── dashboard/
    │   ├── app.py                   # Streamlit entry point (3 interactive tabs)
    │   ├── shared.py                # MongoDB connection pooling, formatting & theme helpers
    │   └── views/                   # `overview.py`, `valuation_ai.py`, `macro_news_sync.py`
    ├── macro/
    │   ├── fred_client.py           # 18 FRED macro series + BeautifulSoup4 FOMC calendar parser
    │   └── macro_backfill.py        # Historical macro backfill & Kafka `annonces` sync
    ├── ml/
    │   └── forecast_job.py          # Multivariate Chronos-2 LoRA GPU (`+14d`, 14d embargo) & `+24h` forecast
    ├── news/
    │   ├── gdelt_client.py          # GDELT 2.0 15m TSV parser (`<PAGE_TITLE>` regex, false-positive filters)
    │   ├── gdelt_backfill.py        # Historical GDELT catch-up
    │   └── finbert_sentiment.py     # GPU batch inference (`ProsusAI/finbert`, batch=256)
    ├── pipeline/
    │   ├── init_mongo.py            # Idempotent MongoDB collection & unique index initialization
    │   ├── backfill_binance.py      # Bulk monthly CSV loader (`data.binance.vision`)
    │   ├── catch_up.py              # Downtime candle replay through Kafka `price`
    │   └── smart_sync.py            # Gap detector & selective Spark/ML orchestration planner
    └── producers/
        ├── binance_producer.py      # Closed 1m candle stream (`k["x"] == True`) -> Kafka `price`
        ├── fred_producer.py         # Hourly US macro monitor -> Kafka `annonces` + MongoDB
        └── gdelt_producer.py        # 15m live news + FinBERT -> Kafka `news` + MongoDB
```

---

## Data Pipeline & Engineering Safeguards

### 1. Sources & Topics (`Kafka`)
| Producer / Loader | Source | Topic | Partitions & Key | Storage Targets |
| :--- | :--- | :--- | :--- | :--- |
| `binance_producer.py` / `catch_up.py` | Binance WebSocket (`1m`), REST, CSV archives | `price` | `3` partitions · `key=symbol` | MongoDB `prix_crypto` · HDFS `/silver/klines_1m` |
| `fred_producer.py` / `macro_backfill.py` | 18 FRED series + `federalreserve.gov` FOMC | `annonces` | `1` partition · `key=type:date` | MongoDB `macro_events`, `macro_daily` · HDFS Bronze/Silver |
| `gdelt_producer.py` / `gdelt_backfill.py` | GDELT 2.0 GKG ZIP feeds (`15m`) | `news` | `1` partition · `key=query_group` | MongoDB `news_articles`, `news_timeline` · HDFS Bronze/Silver |

> **Streaming Architecture Note:** Only the high-frequency `price` topic runs a continuous Spark Structured Streaming consumer (`consumer_price.py`, 10s micro-batches with `/checkpoints/price` recovery). Lower-frequency `annonces` (1h) and `news` (15m) streams publish to Kafka while upserting idempotently to MongoDB.

### 2. Data Quality & Anti-Leakage Controls
- **Deduplication Everywhere:** Kafka idempotent producers (`acks=all`), unique compound indexes across MongoDB collections (`init_mongo.py`), Spark streaming/batch `dropDuplicates`, and dynamic HDFS partition overwrites.
- **Entity Unification & False-Positive Filtering (`gdelt_client.py`):** Maps aliases (`bitcoin`, `btc`, `spot-bitcoin`, `ethereum`, `ether`, `solana`) cleanly to canonical pairs (`BTCUSDT`, `ETHUSDT`, `SOLUSDT`), ignores `<PAGE_LINKS>` URL noise, and excludes geographic/lexical collisions via negative lookahead (e.g., excluding `"Solana Beach"`).
- **Macro Publication Lag Adjustment:** FRED macro indicators are shifted forward to their real-world release availability before forward-filling so regime/ML jobs never read future macroeconomic releases.
- **Purged Out-of-Sample AI Evaluation (`forecast_job.py`):** Chronos-2 LoRA fine-tuning uses 40 past covariates (`14` price technicals, `3` regime ordinals, `13` lagged FRED series, `7` FinBERT/GDELT metrics, `3` BTC cross-asset signals) + `3` known future calendar covariates, strictly separated from evaluation windows by a **14-day embargo gap**.

---

## Quick Start (Windows + Docker Desktop)

### Prerequisites
- **Docker Desktop** (Docker Compose v2)
- **Python 3.11+** (tested with `.venv` on Windows)
- **NVIDIA GPU + CUDA** recommended for `ProsusAI/finbert` & `amazon/chronos-2` LoRA training (falls back to CPU where supported)
- A free **FRED API Key** from [St. Louis Fed](https://fred.stlouisfed.org/docs/api/api_key.html)

### 1. Clone & Configure Environment
```powershell
git clone https://github.com/zouakil/cryptopulse-bigdata.git
cd cryptopulse-bigdata

python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

Copy-Item .env.example .env
# Edit .env and set FRED_API_KEY=<your_key>
```

### 2. Launch Full Pipeline + Dashboard
```powershell
# Standard startup: starts Docker stack, catches up gaps, updates stale jobs, launches producers & UI
powershell -ExecutionPolicy Bypass -File scripts\start.ps1

# Force HDFS archive + baseline + batch live_metrics refresh
powershell -ExecutionPolicy Bypass -File scripts\start.ps1 -Full

# Force full Silver/Gold Spark batch recomputation + FinBERT + Chronos-2 LoRA refresh
powershell -ExecutionPolicy Bypass -File scripts\start.ps1 -Analytics
```

For an initial multi-year historical crypto backfill (optional before first daily analytics runs):
```powershell
.\.venv\Scripts\python.exe src\pipeline\backfill_binance.py
```

---

## Service Endpoints & Useful Commands

| Service | Address / Command | Purpose |
| :--- | :--- | :--- |
| **Streamlit Dashboard** | `http://localhost:8501` | Market Today, History & AI Forecast, Economy & News Impact |
| **Kafka UI** | `http://localhost:8081` | Inspect topics (`price`, `news`, `annonces`), consumer lag & messages |
| **HDFS NameNode UI** | `http://localhost:9870` | Browse `/cryptopulse/bronze`, `/silver`, `/gold` Parquet storage |
| **MongoDB** | `mongodb://localhost:27017` | Database `cryptopulse` operational & serving collections |
| **Kafka Broker** | `localhost:9092` (host) / `kafka:29092` (Docker) | Event backbone (`168h` retention) |
| **Airflow UI** *(optional)* | `docker compose --profile airflow up -d` → `http://localhost:8080` | DAG blueprint (`admin` / `admin`) for `cryptopulse_medallion_pipeline` |

> **Airflow Note:** `scripts/start.ps1` + `src/pipeline/smart_sync.py` is the primary host+Docker orchestrator on Windows (providing direct `.venv` GPU access). The optional `airflow` service exposes the `cryptopulse_medallion_pipeline` DAG definition in the Airflow UI; executing its `BashOperator` tasks directly from inside the stock `apache/airflow` container requires mounting the Docker socket and host Python/GPU dependencies.

Monitor Spark Streaming logs:
```powershell
docker compose logs -f consumer-price
```

Run individual Spark Batch jobs manually:
```powershell
docker compose run --rm batch-archive --days 14
docker compose run --rm batch-baseline
docker compose run --rm batch-metrics --days 30
docker compose run --rm batch-resample
docker compose run --rm batch-regime
docker compose run --rm batch-event-study
```
