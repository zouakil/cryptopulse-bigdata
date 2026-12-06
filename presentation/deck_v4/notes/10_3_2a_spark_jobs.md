Voici exactement ce que fait chaque composant **Apache Spark** de bout en bout :
- **Streaming continu (`consumer_price.py`, trigger 10s) :** lit Kafka `price`, calcule rendement log `ret_1m` et amplitude `range_pct`, écrit `prix_crypto`, et calcule les alertes `z-score` sur fenêtre de `30 minutes` dans `live_metrics` (`high` si `z ≥ 2`, `extreme` si `z ≥ 3`).
- **Batch 1 (`archive_job.py`) :** exporte `prix_crypto` vers **HDFS Silver** (`/silver/klines_1m`) en Parquet partitionné par jour (`date=YYYY-MM-DD`).
- **Batch 2 (`baseline_job.py`) :** lit HDFS `klines_1m` pour calculer la médiane et MAD normales de chaque `(actif, heure UTC)` dans Mongo `baseline_zscore` (`72` documents).
- **Batch 3 (`metrics_job.py`) :** recalcule `live_metrics` sur les périodes passées après un backfill ou une coupure.
- **Batch 4 (`silver_resample_job.py`) :** ré-échantillonne les minutes HDFS en barres `1h` (`217k`) et `1d` (`9k`) vers HDFS et MongoDB, et copie macro/news sur HDFS.
- **Batch 5 (`regime_job.py`) :** croise les barres `1d` avec FRED décalée (`+1` à `+60 j`) et moyennes mobiles `50j/200j` pour produire les régimes et probabilités historiques Gold.
- **Batch 6 (`event_study_job.py` + `q1_subsecond_job.py`) :** calcule les courbes d'impact `Q1`, `Q2` et `Q3` autour de `t = 0`.