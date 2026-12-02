"""Apache Airflow DAG orchestrating CryptoPulse Bronze -> Silver -> Gold & GPU ML pipelines."""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

DEFAULT_ARGS = {
    "owner": "cryptopulse",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
}

with DAG(
    dag_id="cryptopulse_medallion_pipeline",
    default_args=DEFAULT_ARGS,
    description="End-to-end CryptoPulse orchestration (Binance, FRED, GDELT, FinBERT, Spark, Chronos-2 LoRA)",
    schedule_interval="0 */6 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["cryptopulse", "medallion", "ml"],
) as dag:
    PROJECT_DIR = "/opt/cryptopulse"
    COMPOSE_CMD = f"cd {PROJECT_DIR} && docker compose"

    t_catchup = BashOperator(
        task_id="catch_up_candles",
        bash_command=f"cd {PROJECT_DIR} && python src/pipeline/catch_up.py --auto-backfill --wait",
    )

    t_macro = BashOperator(
        task_id="macro_fred_sync",
        bash_command=f"cd {PROJECT_DIR} && python src/macro/macro_backfill.py",
    )

    t_news = BashOperator(
        task_id="gdelt_news_sync",
        bash_command=f"cd {PROJECT_DIR} && python src/news/gdelt_backfill.py --auto-catchup",
    )

    t_finbert = BashOperator(
        task_id="finbert_gpu_sentiment",
        bash_command=f"cd {PROJECT_DIR} && python src/news/finbert_sentiment.py",
    )

    t_q1_1s = BashOperator(
        task_id="q1_subsecond_study",
        bash_command=f"cd {PROJECT_DIR} && python src/batch/q1_subsecond_job.py",
    )

    t_archive = BashOperator(
        task_id="spark_silver_archive",
        bash_command=f"{COMPOSE_CMD} run --rm batch-archive --days 14",
    )

    t_resample = BashOperator(
        task_id="spark_silver_resample",
        bash_command=f"{COMPOSE_CMD} run --rm batch-resample",
    )

    t_regimes = BashOperator(
        task_id="spark_gold_regimes",
        bash_command=f"{COMPOSE_CMD} run --rm batch-regime",
    )

    t_events = BashOperator(
        task_id="spark_gold_event_studies",
        bash_command=f"{COMPOSE_CMD} run --rm batch-event-study",
    )

    t_forecast = BashOperator(
        task_id="gpu_chronos2_lora_forecast",
        bash_command=f"cd {PROJECT_DIR} && python src/ml/forecast_job.py --stage all",
    )

    t_mark_synced = BashOperator(
        task_id="record_sync_checkpoint",
        bash_command=f"cd {PROJECT_DIR} && python src/pipeline/smart_sync.py --mark-synced",
    )

    t_catchup >> [t_macro, t_news]
    t_news >> t_finbert
    t_macro >> t_q1_1s
    [t_catchup, t_macro, t_finbert] >> t_archive >> t_resample >> t_regimes
    [t_regimes, t_q1_1s] >> t_events
    [t_regimes, t_finbert] >> t_forecast
    [t_events, t_forecast] >> t_mark_synced
